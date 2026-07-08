"""
You are allowed use necessary python libraries.
You are not allowed to have any global function or variables.
"""
import time
import warnings
import pandas as pd # pip install pandas
from mpi4py import MPI # pip install mpi4py
from typing import List, Tuple

class MPISolution:
    """
    You are allowed to implement as many methods as you wish
    """
    def __init__(self, dataset_path=None, dataset_size=None):
        self.dataset_path = dataset_path
        self.dataset_size = dataset_size

    def run(self)->Tuple[int,List,List,float]:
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
        rscores = None
        if self.is_root():
            # Read the RScore column as a series from the dataset CSV file
            # Note: Reading file chunks can be parallelized, but in practice, it typically hurts performance
            rscores = pd.read_csv(self.dataset_path, usecols=["RScore"]).squeeze("columns")
            if len(rscores) != self.dataset_size:
                warnings.warn(f"file {self.dataset_path} contains {len(rscores)} rows of data but dataset_size is {self.dataset_size}; ignoring dataset_size")
        # Step 1: In parallel, compute count(*) where RScore < 4
        # Get the chunk for the current process and chunk sizes
        chunk, chunk_sizes = self.scatter_data(rscores)
        # Compute the partial count for the current chunk
        partial_count = self.partial_count(chunk)
        # Gather partial counts from all processes
        partial_counts = MPI.COMM_WORLD.gather(partial_count, root=0)
        # Step 2: If root, compute the total count (this step cannot be parallelized)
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

    def partial_count(self, chunk):
        """
        Returns the partial count for chunk.
        """
        # Get the number of rows in the chunk series where the value is less than 4.
        # This corresponds to the number of reviews where RScore < 4.
        count = (chunk < 4).sum() # True is 1 and False is 0, so sum returns the count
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

