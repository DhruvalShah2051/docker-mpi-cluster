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

    def run(self)->tuple[str,list,list,float]:
        """
        Returns the tuple of (final_answer,chunkSizePerThread,answerPerThread,totalTimeTaken)
        """
        start_time = time.time()
        try:
            result = self.exec()
        except Exception as ex:
            result = (str(ex), [], [])
        elapsed_time = time.time() - start_time
        return (*result, elapsed_time)

    def exec(self) -> tuple[str, list, list]:
        """
        Returns the final answer, chunk sizes, and partial answers.
        """
        # If root, load data
        df = None
        if self.is_root():
            # Read the BId, UId, UName, and RScore columns as a dataframe from the dataset CSV file
            # Note: Reading file chunks can be parallelized, but in practice, it typically hurts performance
            df = pd.read_csv(self.dataset_path, usecols=["BId", "UId", "UName", "RScore"])
            if len(df) != self.dataset_size:
                warnings.warn(f"file {self.dataset_path} contains {len(df)} rows of data but dataset_size is {self.dataset_size}; ignoring dataset_size")
        # Step 1: In parallel, group by UId and compute sum(RScore) and count(RScore) per group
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
            # Group by UId and BId to consolidate duplicate pairs across partial groups
            uid_bid_groups_df = concatenated_groups_df.groupby(["UId", "BId"]).agg(
                UName=("UName", "first"),
                RScore_total_sum=("RScore_sum", "sum"),
                RScore_total_count=("RScore_count", "sum")
            ).reset_index()
            # Group by UId to compute the final aggregates
            final_grouped_df = uid_bid_groups_df.groupby("UId").agg(
                BId_count=("BId", "nunique"),
                UName=("UName", "first"),
                RScore_total_sum=("RScore_total_sum", "sum"),
                RScore_total_count=("RScore_total_count", "sum")
            ).reset_index()
            # Compute the overall average RScore
            final_grouped_df["RScore_avg"] = final_grouped_df["RScore_total_sum"] / final_grouped_df["RScore_total_count"]
            # Select the needed columns only
            final_grouped_df = final_grouped_df[["BId_count", "UName", "RScore_avg"]]
        # Step 3: In parallel, filter rows with RScore_avg = 5
        # Get the chunk for the current process and chunk sizes
        chunk, chunk_sizes = self.scatter_data(final_grouped_df)
        # Compute the partial filter for the current chunk
        partial_filter = self.partial_filter(chunk)
        # Gather partial filters from all processes
        partial_filters = MPI.COMM_WORLD.gather(partial_filter, root=0)
        # Step 4: If root, merge partial filters (this step cannot be parallelized)
        final_filtered_df = None
        if self.is_root():
            # Concatenate all partial filters
            concatenated_filters_df = pd.concat(partial_filters)
            # Select the needed columns only
            final_filtered_df = concatenated_filters_df[["BId_count", "UName"]]
        # Step 5: In parallel, find the max of the books count
        # Get the chunk for the current process and chunk sizes
        book_counts = None if final_filtered_df is None else final_filtered_df["BId_count"]
        chunk, chunk_sizes = self.scatter_data(book_counts)
        # Compute the partial max for the current chunk
        partial_max = self.partial_max(chunk)
        # Gather partial maxes from all processes
        partial_maxes = MPI.COMM_WORLD.gather(partial_max, root=0)
        # If root, compute the overall max and get the result
        names_str = None
        if self.is_root():
            # Step 6: Compute the overall max (this step cannot be parallelized)
            overall_max = max(partial_maxes)
            # Step 7: Get the user name(s) for the max books count (this step can be parallelized but in this case
            # my experiments show that it's not worth the overhead)
            names = final_filtered_df[final_filtered_df["BId_count"] == overall_max]["UName"].unique()
            names_str = ", ".join(names)
        return (names_str, chunk_sizes, partial_maxes)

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
        For chunk, groups by UId and BId and computes first(UName), sum(RScore), and count(RScore) per group
        and returns the result.
        """
        grouped_df = chunk.groupby(["UId", "BId"]).agg(
            # Since, according to the assignment PDF, a "single user may have multiple names", we take the first name
            # associated with each UId as the user name.
            UName=("UName", "first"),
            RScore_sum=("RScore", "sum"),
            RScore_count=("RScore", "count")
        ).reset_index()
        return grouped_df

    def partial_filter(self, chunk):
        """
        For chunk, filters rows with RScore_avg = 5 and returns the result.
        """
        filtered_df = chunk[chunk["RScore_avg"] == 5].reset_index()
        return filtered_df

    def partial_max(self, chunk):
        """
        Computes the partial max for chunk and returns it.
        """
        return chunk.max()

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

