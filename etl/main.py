"""Main module for the ETL process of extracting and processing card data."""

import argparse
import logging

from services.data_service import DataService
from services.decode_service import DecodeService
from util import (
    print_splash,
    BColors,
    GAME_PATH,
    OCG_GAME_PATH,
    NUM_THREADS,
    clear_directory,
)


def decode_card_data() -> None:
    """Decode card data by decrypting description index names and IDs."""
    service = DecodeService()
    service.decrypt_desc_indx_name()
    service.decrypt_ids()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--review-fields",
        action="store_true",
        help="ask about fields whose board layout could not be detected "
        "automatically, instead of leaving them out",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="[%(asctime)s|%(name)s|%(levelname)s]: %(message)s",
    )
    logger = logging.getLogger("main")

    print_splash()
    DONE_MESSAGE = BColors.OKCYAN + "Done" + BColors.ENDC

    logger.info(
        '%sGame path: "%s"%s',
        BColors.OKCYAN,
        GAME_PATH,
        BColors.ENDC,
    )
    logger.info(
        '%sOCG game path: "%s"%s',
        BColors.OKCYAN,
        OCG_GAME_PATH or "Not configured",
        BColors.ENDC,
    )
    logger.info(
        "%sWorker limit: %d%s",
        BColors.OKCYAN,
        NUM_THREADS,
        BColors.ENDC,
    )

    data_service = DataService()

    data_service.create_temp_folders()

    logger.info("Getting ids...")
    data_service.get_ids()
    logger.info(DONE_MESSAGE)

    logger.info("Decoding card data...")
    decode_card_data()
    logger.info(DONE_MESSAGE)

    logger.info("Getting card names...")
    data_service.get_card_data()
    logger.info(DONE_MESSAGE)

    logger.info("Cleaning data...")
    data_service.clean_data(review_fields=args.review_fields)
    logger.info(DONE_MESSAGE)

    logger.info("Writing data...")
    data_service.write_data()
    logger.info(DONE_MESSAGE)

    logger.info("Removing temporary files...")
    clear_directory("./etl/services/temp")
    logger.info(DONE_MESSAGE)

    logger.info("%sETL Finished%s", BColors.OKGREEN, BColors.ENDC)
