"""
You are allowed use necessary python libraries.
You are not allowed to have any global function or variables.
"""
import time
import warnings
import pandas as pd # pip install pandas
from mpi4py import MPI # pip install mpi4py

class MPISolution:
    """
    You are allowed to implement as many methods as you wish
    """
    def __init__(self, dataset_path=None, dataset_size=None):
        self.dataset_path = dataset_path
        self.dataset_size = dataset_size

    def run(self)->tuple[int,list,list,float]:
        """
        Returns the tuple of computed result and time taken. eg., ("I am final Result", 3.455)
        """
        start_time = time.time()
        try:
            result = self.exec()
        except Exception as ex:
            result = (str(ex), [], [])
        elapsed_time = time.time() - start_time
        return (*result, elapsed_time)

    def exec(self) -> tuple[int, list, list]:
        """
        Returns the final answer, chunk sizes, and partial answers.
        """
        # If root, load data
        df = None
        if self.is_root():
            # Read the BId, BPrice, and RScore columns as a dataframe from the dataset CSV file
            # Note: Reading file chunks can be parallelized, but in practice, it typically hurts performance
            df = pd.read_csv(self.dataset_path, usecols=["BId", "BPrice", "RScore"])
            if len(df) != self.dataset_size:
                warnings.warn(f"file {self.dataset_path} contains {len(df)} rows of data but dataset_size is {self.dataset_size}; ignoring dataset_size")
        # Step 1: In parallel, group by BId and compute sum(RScore), count(RScore), min(BPrice), and max(BPrice) per group
        # Note: Filtering by BPrice = 1 first and then calculating average RScore is not valid since the assignment asked for
        # the overall average RScore. That's why I calculate min(BPrice) and max(BPrice) first and then filter by min(BPrice) = 1
        # and max(BPrice) = 1.
        # Get the chunk for the current process and chunk sizes
        chunk, chunk_sizes = self.scatter_data(df)
        # Compute the partial group for the current chunk
        partial_group = self.partial_group(chunk)
        # Gather partial groups from all processes
        partial_groups = MPI.COMM_WORLD.gather(partial_group, root=0)
        # Step 2: If root, merge partial groups (this step cannot be parallelized)
        final_grouped_df = None
        if self.is_root():
            # Concatenate all partial groups
            concatenated_groups_df = pd.concat(partial_groups)
            # Group by UId to compute the final aggregates
            final_grouped_df = concatenated_groups_df.groupby("BId").agg(
                RScore_total_sum=("RScore_sum", "sum"),
                RScore_total_count=("RScore_count", "sum"),
                BPrice_min=("BPrice_min", "min"),
                BPrice_max=("BPrice_max", "max")
            ).reset_index()
            # Compute the overall average RScore
            final_grouped_df["RScore_avg"] = final_grouped_df["RScore_total_sum"] / final_grouped_df["RScore_total_count"]
            # Select the needed columns only
            final_grouped_df = final_grouped_df[["BId", "RScore_avg", "BPrice_min", "BPrice_max"]]
        # Step 3: In parallel, compute count(BId) where RScore_avg = 5 and BPrice_min = 1 and BPrice_max = 1
        # Get the chunk for the current process and chunk sizes
        chunk, chunk_sizes = self.scatter_data(final_grouped_df)
        # Compute the partial count for the current chunk
        partial_count = self.partial_count(chunk)
        # Gather partial counts from all processes
        partial_counts = MPI.COMM_WORLD.gather(partial_count, root=0)
        # Step 4: If root, compute the total count (this step cannot be parallelized)
        total_count = None
        if self.is_root():
            total_count = sum(partial_counts)
        return (total_count, chunk_sizes, partial_counts)

    def is_root(self) -> bool:
        return MPI.COMM_WORLD.Get_rank() == 0

    def scatter_data(self, data):
        """
        Returns the chunk for the current process and chunk sizes for data.
        If not root, returns None as chunk sizes.
        """
        chunks = None
        chunk_sizes = None
        if self.is_root():
            num_of_processes = MPI.COMM_WORLD.Get_size()
            quotient = len(data) // num_of_processes
            remainder = len(data) % num_of_processes
            chunk_sizes = [quotient + 1 if i < remainder else quotient for i in range(num_of_processes)]
            chunks = []
            start = 0
            for chunk_size in chunk_sizes:
                end = start + chunk_size
                chunks.append(data[start:end])
                start = end
        # Scatter the chunks to all processes
        chunk = MPI.COMM_WORLD.scatter(chunks, root=0)
        return (chunk, chunk_sizes)

    def partial_group(self, chunk):
        """
        For chunk, groups by BId and computes sum(RScore), count(RScore), min(BPrice), and max(BPrice) per group
        and returns the result.
        """
        grouped_df = chunk.groupby("BId").agg(
            RScore_sum=("RScore", "sum"),
            RScore_count=("RScore", "count"),
            BPrice_min=("BPrice", "min"),
            BPrice_max=("BPrice", "max")
        ).reset_index()
        return grouped_df

    def partial_count(self, chunk):
        """
        For chunk, computes count(BId) where RScore_avg = 5 and BPrice_min = 1 and BPrice_max = 1
        and returns the result.
        """
        filtered_df = chunk[
            (chunk["RScore_avg"] == 5) &
            (chunk["BPrice_min"] == 1) &
            (chunk["BPrice_max"] == 1)
        ]
        count = len(filtered_df["BId"])
        return count

if __name__ == '__main__':
    solution = MPISolution(dataset_path="Books_rating.csv", dataset_size=3000000)
    final_answer,chunkSizePerThread,answerPerThread,totalTimeTaken = solution.run()
    # print(final_answer, totalTimeTaken)
    if MPI.COMM_WORLD.Get_rank() == 0:
        print({
            "final_answer": final_answer,
            "chunkSizePerThread": chunkSizePerThread,
            "answerPerThread": answerPerThread,
            "totalTimeTaken": totalTimeTaken,
        })

