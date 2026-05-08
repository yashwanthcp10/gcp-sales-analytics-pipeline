import os, logging, glob
from google.cloud import storage
from google.cloud.exceptions import GoogleCloudError
from logging.handlers import RotatingFileHandler

log_handler = RotatingFileHandler("Upload.log",maxBytes=5*1024*1024, backupCount=3)
logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
log_handler.setFormatter(log_handler)

logger = logging.getLogger()
logger.setLevel(logging.INFO)
logger.addHandler(log_handler)

def ingest_to_gcs(bucket_name, gcs_folder):
    gcl = storage.Client()
    bucket = gcl.get_bucket(bucket_name)

    paths = glob.glob(r"C:\Users\Yashwanth Gowda\Desktop\Data_Engineering\Practice_dataset\*.csv")

    files = [file for file in paths if os.path.isfile(file)]
    if not files:
        logger.warning(f"No files available at {paths}")

    try:   
        for file in files:
            blob = bucket.blob(f"{gcs_folder}/{os.path.basename(file)}")
            blob.upload_from_filename(file)
            logger.info(f"{file} uploaded")
    except GoogleCloudError as e:
        logger.error(f"failed {file}: {e}")

if __name__=="__main__":
    ingest_to_gcs("elepractice","raw_data")