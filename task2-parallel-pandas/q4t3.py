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

    def run(self)->tuple[dict[str:float],list,list,float]:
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

    def exec(self) -> tuple[dict[str:float], list, list]:
        """
        Returns the final answer, chunk sizes, and partial answers.
        """
        # If root, load data
        df = None
        if self.is_root():
            # Read the BId, BTitle, BPrice, and RScore columns as a dataframe from the dataset CSV file
            # Note: Reading file chunks can be parallelized, but in practice, it typically hurts performance
            df = pd.read_csv(self.dataset_path, usecols=["BId", "BTitle", "BPrice", "RScore"])
            if len(df) != self.dataset_size:
                warnings.warn(f"file {self.dataset_path} contains {len(df)} rows of data but dataset_size is {self.dataset_size}; ignoring dataset_size")
        # Step 1: In parallel, group by BId and compute sum(RScore) and count(RScore) per group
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
                BTitle=("BTitle", "first"),
                BPrice=("BPrice", "max"),
                RScore_total_sum=("RScore_sum", "sum"),
                RScore_total_count=("RScore_count", "sum")
            ).reset_index()
            # Compute the overall average RScore
            final_grouped_df["RScore_avg"] = final_grouped_df["RScore_total_sum"] / final_grouped_df["RScore_total_count"]
            # Select the needed columns only
            final_grouped_df = final_grouped_df[["BTitle", "BPrice", "RScore_avg"]]
        # Step 3: In parallel, filter rows with RScore_avg < 3
        # Get the chunk for the current process and chunk sizes
        chunk, chunk_sizes = self.scatter_data(final_grouped_df)
        # Compute the partial filter for the current chunk
        partial_filter = self.partial_filter(chunk)
        # Gather partial filters from all processes
        partial_filters = MPI.COMM_WORLD.gather(partial_filter, root=0)
        # If root, merge partial filters and get the result
        top_10_dict = None
        if self.is_root():
            # Step 4: Merge partial filters (this step cannot be parallelized)
            # Concatenate all partial filters
            concatenated_filters_df = pd.concat(partial_filters)
            # Select the needed columns only
            final_filtered_df = concatenated_filters_df[["BTitle", "BPrice"]]
            # Step 5: Get the top 10 rows by highest price (this step can be parallelized but in this case
            # my experiments show that it's not worth the overhead)
            sorted_df = final_filtered_df.sort_values(by="BPrice", ascending=False)
            top_10_df = sorted_df.head(10)
            # Convert to a dict
            top_10_dict = dict(zip(top_10_df["BTitle"], top_10_df["BPrice"]))
        return (top_10_dict, chunk_sizes, partial_filters)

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
        For chunk, groups by BId and computes first(BTitle), max(BPrice), sum(RScore), and count(RScore) per group
        and returns the result.
        """
        grouped_df = chunk.groupby("BId").agg(
            # Since, according to the assignment PDF, a "single book may have multiple titles", we take the first title
            # associated with each BId as the book title.
            BTitle=("BTitle", "first"),
            # Since there is no assumption about the relationship between BId and BPrice, we take the max of the price(s)
            # associated with each BId as the book price.
            BPrice=("BPrice", "max"),
            RScore_sum=("RScore", "sum"),
            RScore_count=("RScore", "count")
        ).reset_index()
        return grouped_df

    def partial_filter(self, chunk):
        """
        For chunk, drops rows with BPrice = NaN and filters rows with RScore_avg < 3
        and returns the result.
        """
        filtered_df = chunk.dropna(subset=["BPrice"])
        filtered_df = filtered_df[filtered_df["RScore_avg"] < 3].reset_index()
        return filtered_df

if __name__ == '__main__':
    solution = MPISolution(dataset_path="Books_rating.csv", dataset_size=3000000)
    final_answer,chunkSizePerThread,answerPerThread,totalTimeTaken = solution.run()
    # print(final_answer, totalTimeTaken)
    if MPI.COMM_WORLD.Get_rank() == 0:
        print({
            "final_answer": final_answer,
            "chunkSizePerThread": chunkSizePerThread,
            # To print a summary of dataframes
            "answerPerThread": [str(df) for df in answerPerThread],
            # To print the entire dataframes as lists of tuples
            # "answerPerThread": [list(df.itertuples(index=False, name=None)) for df in answerPerThread],
            # To print the size of dataframes
            # "answerPerThread": [len(df) for df in answerPerThread],
            "totalTimeTaken": totalTimeTaken,
        })

