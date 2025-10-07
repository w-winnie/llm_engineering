from datetime import datetime
from tqdm import tqdm
from datasets import load_dataset, load_from_disk, DownloadMode
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from items import Item
import glob
import os
from datasets import Dataset, concatenate_datasets


CHUNK_SIZE = 1000
MIN_PRICE = 0.5
MAX_PRICE = 999.49

class ItemLoader:


    def __init__(self, name):
        self.name = name
        self.dataset = None
        # self.load_in_parallel = self.load_in_parallel_threads


    def from_datapoint(self, datapoint):
        """
        Try to create an Item from this datapoint
        Return the Item if successful, or None if it shouldn't be included
        """
        try:
            price_str = datapoint['price']
            if price_str:
                price = float(price_str)
                if MIN_PRICE <= price <= MAX_PRICE:
                    item = Item(datapoint, price)
                    return item if item.include else None
        except ValueError:
            return None

    def from_chunk(self, chunk):
        """
        Create a list of Items from this chunk of elements from the Dataset
        """
        batch = []
        for datapoint in chunk:
            result = self.from_datapoint(datapoint)
            if result:
                batch.append(result)
        return batch

    def chunk_generator(self):
        """
        Iterate over the Dataset, yielding chunks of datapoints at a time
        """
        size = len(self.dataset)
        for i in range(0, size, CHUNK_SIZE):
            yield self.dataset.select(range(i, min(i + CHUNK_SIZE, size)))

    def load_in_parallel(self, workers):
        """
        Use concurrent.futures to farm out the work to process chunks of datapoints -
        This speeds up processing significantly, but will tie up your computer while it's doing so!
        """
        results = []
        chunk_count = (len(self.dataset) // CHUNK_SIZE) + 1
        # with ProcessPoolExecutor(max_workers=workers) as pool:
        #     for batch in tqdm(pool.map(self.from_chunk, self.chunk_generator()), total=chunk_count):
        #         results.extend(batch)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for batch in tqdm(pool.map(self.from_chunk, self.chunk_generator()), total=chunk_count, desc="Processing chunks"):
                results.extend(batch)

        for result in results:
            result.category = self.name
        return results
    

    # def load_in_parallel(self, workers):
    #     results = []
    #     chunk_count = (len(self.dataset) // CHUNK_SIZE) + 1
    #     with ThreadPoolExecutor(max_workers=workers) as pool:
    #         for batch in tqdm(pool.map(self.from_chunk, self.chunk_generator()), total=chunk_count):
    #             results.extend(batch)
    #     for result in results:
    #         result.category = self.name
    #     return results

    # def from_chunk_static(chunk, name):
    #     batch = []
    #     for datapoint in chunk:
    #         try:
    #             price_str = datapoint['price']
    #             if price_str:
    #                 price = float(price_str)
    #                 if 0.5 <= price <= 999.49:
    #                     item = Item(datapoint, price)
    #                     if item.include:
    #                         item.category = name
    #                         batch.append(item)
    #         except ValueError:
    #             continue
    #     return batch

    # def load_in_parallel(self, workers):
    #     results = []
    #     chunk_count = (len(self.dataset) // CHUNK_SIZE) + 1
    #     chunks = list(self.chunk_generator())

    #     with ProcessPoolExecutor(max_workers=workers) as pool:
    #         futures = [pool.submit(from_chunk_static, chunk, self.name) for chunk in chunks]
    #         for future in tqdm(as_completed(futures), total=chunk_count):
    #             results.extend(future.result())

    #     return results

   
    # def load(self, workers=2):
    #     """
    #     Load in this dataset; the workers parameter specifies how many processes
    #     should work on loading and scrubbing the data
    #     """
    #     start = datetime.now()
    #     print(f"Loading dataset {self.name}", flush=True)

    #     # self.dataset = load_dataset("McAuley-Lab/Amazon-Reviews-2023", f"raw_meta_{self.name}", split="full", trust_remote_code=True)

    #     LOCAL_DATASET_CACHE = r"D:\Projects\datasets\hf"

    #     self.dataset = load_dataset(
    #         "McAuley-Lab/Amazon-Reviews-2023",
    #         f"raw_meta_{self.name}",
    #         split="full",
    #         trust_remote_code=True,
    #         cache_dir=LOCAL_DATASET_CACHE,
    #         download_mode="reuse_dataset_if_exists",
    #     )


    #     # LOCAL_DATASET_ROOT = r"D:\Projects\datasets\hf\datasets\McAuley-Lab___amazon-reviews-2023"

    #     # self.dataset = load_dataset(
    #     #     LOCAL_DATASET_ROOT,
    #     #     f"raw_meta_{self.name}",
    #     #     split="full",
    #     #     trust_remote_code=True
    #     # )


    #     # self.dataset = load_dataset(
    #     #     "McAuley-Lab/Amazon-Reviews-2023",
    #     #     f"raw_meta_{self.name}",
    #     #     split="full",
    #     #     trust_remote_code=True,
    #     #     download_mode="reuse_dataset_if_exists"
    #     # )


    #     print(f"Loaded {self.name} with {len(self.dataset):,} datapoints", flush=True)


    #     # Limit to 1,000,000 examples if it's larger
    #     if len(self.dataset) > 1_000_000:
    #         self.dataset = self.dataset.select(range(1_000_000))

    #     results = self.load_in_parallel(workers)
    #     finish = datetime.now()
    #     print(f"Completed {self.name} with {len(results):,} datapoints in {(finish-start).total_seconds()/60:.1f} mins", flush=True)
    #     return results

    

    def load(self, workers=5):
        """
        Load from multiple local .arrow files for this category
        """
        start = datetime.now()
        print(f"Loading dataset {self.name} from local arrow files", flush=True)

        # Base path where arrow files are stored
        base_path = fr"D:\Projects\datasets\hf\datasets\McAuley-Lab___amazon-reviews-2023\raw_meta_{self.name}\0.0.0\16b76e0823d73bb8cff1e9c5e3e37dbc46ae3daee380417ae141f5e67d3ea8e8"
        
        # Recursively find all .arrow files under this directory
        arrow_files = glob.glob(os.path.join(base_path, "**", "amazon-reviews-2023-full*.arrow"), recursive=True)

        if not arrow_files:
            raise FileNotFoundError(f"No .arrow files found for category {self.name} in {base_path}")

        print(f"Found {len(arrow_files)} arrow files")

        # Load and concatenate all arrow files
        datasets = [Dataset.from_file(file) for file in arrow_files]
        self.dataset = concatenate_datasets(datasets)

        print(f"Loaded {self.name} with {len(self.dataset):,} datapoints", flush=True)

        # Limit to 1,000,000 examples if it's larger
        if len(self.dataset) > 1_000_000:
            self.dataset = self.dataset.select(range(1_000_000))

        results = self.load_in_parallel(workers)
        finish = datetime.now()
        print(f"Completed {self.name} with {len(results):,} datapoints in {(finish-start).total_seconds()/60:.1f} mins", flush=True)
        return results
