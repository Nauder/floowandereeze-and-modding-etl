"""Service for handling data processing and management."""

import json
import logging
import os
import zlib
from concurrent.futures import as_completed
from dataclasses import asdict
from os.path import isfile
from typing import Any, Dict, List, Tuple
from datetime import datetime
from pathlib import Path

from pandas import DataFrame, Series, read_parquet

from util import (
    EXCLUDED_SLEEVES,
    GAME_PATH,
    OCG_GAME_PATH,
    IdsData,
    get_data_wrapper,
    merge_nested_dict_lists,
    merge_nested_dicts,
    NUM_THREADS,
    STREAMING_PATH,
    OCG_STREAMING_PATH,
    COIN_SIZES,
    ICON_SIZES,
)

from .summon_animation import cutin_dataframe
from .music import merge_music, music_dataframe
from .game_service import GameService
from .card_icon_names import get_card_icon_name
from .scan_service import AssetDirectory, scan_directory, scan_executor

AssetRoot = Tuple[bool, str, str, bool]

CLEAN_DATA_PATH = "./etl/services/temp/data.json"
FIELDS_EXPORT_PATH = "./data/fields.parquet"
FIELD_SOURCES = ("detected", "previous", "manual")
BOARD_EDGES = ("board_left", "board_top", "board_right", "board_bottom")


class DataService:
    """Service class for handling data operations."""

    def __init__(self) -> None:
        """Initialize the DataService with a GameService instance."""
        self.game_service = GameService()
        self.logger = logging.getLogger("DataService")
        self.processed = 0
        self.total_dirs = 0

    def clean_data(self, review_fields: bool = False) -> None:
        """Clean and validate the extracted data.

        Args:
            review_fields: Ask on the console about fields whose layout could
                not be detected and has no earlier label. Defaults to False,
                which leaves such fields out of the export with a warning.
        """
        with open(
            "./etl/services/temp/data_dirty.json", "r", encoding="utf-8"
        ) as data_file:
            data = json.load(data_file)

            self.logger.info("Removing bad icons and coins")
            for asset_type, size in zip(["icon", "coin"], [ICON_SIZES, COIN_SIZES]):
                to_remove = []

                for key, value in data[asset_type].items():
                    if len(value) != 3 or not key.isdigit():
                        to_remove.append(key)
                    else:
                        art_list = self.game_service.unity_service.sort_sprite_list(
                            value, size
                        )
                        if not art_list or len(art_list) != 3:
                            to_remove.append(key)

                for key in to_remove:
                    del data[asset_type][key]

            self.logger.info("Removing bad deck boxes")
            to_remove = []

            for key, value in data["deck_box"].items():
                if len(value) != 7 or not key.isdigit():
                    to_remove.append(key)
                if (
                    not {
                        "large",
                        "o_large",
                        "r_large",
                        "o_medium",
                        "r_medium",
                        "medium",
                        "small",
                    }.issubset(value.keys())
                    and key not in to_remove
                ):
                    to_remove.append(key)

            for key in to_remove:
                del data["deck_box"][key]

            self.logger.info("Removing bad sleeves")
            to_remove = []

            for key, value in enumerate(data["sleeve"]):
                if value in EXCLUDED_SLEEVES:
                    to_remove.append(key)

            for key in sorted(to_remove, reverse=True):
                del data["sleeve"][key]

            self.logger.info("Removing bad wallpapers")
            to_remove = []

            for key in data["wallpaper"]:
                if len(data["wallpaper"][key]) != 3:
                    to_remove.append(key)

            for key in to_remove:
                del data["wallpaper"][key]

            data["field"] = self.resolve_fields(data, review_fields)

            with open(
                "./etl/services/temp/data.json", "w", encoding="utf-8"
            ) as clean_file:
                json.dump(data, clean_file)

    def resolve_fields(
        self, data: Dict[str, Any], review_fields: bool = False
    ) -> Dict[str, Dict[str, Any]]:
        """Decide each field's layout for the export.

        A reliable detection wins. Otherwise an earlier label for the same
        bundle is kept, from the previous run or the current fields export.
        Remaining fields are asked about when ``review_fields`` is set, and
        left out with a warning otherwise.

        Args:
            data: Extracted data with a ``field`` list of bundles and, when
                available, a ``field_layout`` mapping of detections.
            review_fields: Whether to ask on the console about undecided fields.

        Returns:
            Layout per bundle, with ``bottom``, ``flipped``, ``source`` and the
            detected board rectangle when the detection was used.
        """
        layouts = dict(data.get("field_layout") or {})
        previous = self.load_previous_fields()
        fields: Dict[str, Dict[str, Any]] = {}
        counts = dict.fromkeys(FIELD_SOURCES, 0)
        left_out = []

        for bundle in sorted(set(data.get("field", []))):
            layout = layouts.get(bundle)
            if layout is None:
                # Intermediate files written before detection existed.
                layout = self.detect_missing_layout(bundle)
                layouts[bundle] = layout
            earlier = previous.get(bundle)

            if layout.get("reliable"):
                entry = {
                    "bottom": bool(layout["bottom"]),
                    "flipped": bool(layout["flipped"]),
                    "source": "detected",
                    **{edge: layout[edge] for edge in BOARD_EDGES},
                }
                if earlier and (earlier["bottom"], earlier["flipped"]) != (
                    entry["bottom"],
                    entry["flipped"],
                ):
                    self.logger.warning(
                        "Field %s: detected bottom=%s flipped=%s replaces the "
                        "earlier bottom=%s flipped=%s",
                        bundle,
                        entry["bottom"],
                        entry["flipped"],
                        earlier["bottom"],
                        earlier["flipped"],
                    )
            elif earlier:
                entry = {
                    "bottom": earlier["bottom"],
                    "flipped": earlier["flipped"],
                    "source": "previous",
                }
            elif review_fields:
                entry = self.review_field(bundle, layout)
            else:
                entry = None

            if entry is None:
                left_out.append(bundle)
            else:
                fields[bundle] = entry
                counts[entry["source"]] += 1

        data["field_layout"] = layouts
        self.logger.info(
            "Fields: %d detected, %d kept from earlier labels, %d reviewed, "
            "%d left out",
            counts["detected"],
            counts["previous"],
            counts["manual"],
            len(left_out),
        )
        if left_out:
            self.logger.warning(
                "Fields left out because their board layout is unknown: %s. "
                "Run with field review enabled to label them.",
                ", ".join(left_out),
            )
        return fields

    def load_previous_fields(self) -> Dict[str, Dict[str, bool]]:
        """Collect earlier field labels: the last run's, then the export's.

        Returns:
            ``bottom`` and ``flipped`` per bundle.
        """
        previous: Dict[str, Dict[str, bool]] = {}
        if isfile(FIELDS_EXPORT_PATH):
            try:
                frame = read_parquet(FIELDS_EXPORT_PATH)
                for row in frame.itertuples(index=False):
                    previous[row.bundle] = {
                        "bottom": bool(row.bottom),
                        "flipped": bool(row.flipped),
                    }
            except (OSError, ValueError, AttributeError) as error:
                self.logger.warning("Could not read earlier field labels: %s", error)
        if isfile(CLEAN_DATA_PATH):
            try:
                with open(CLEAN_DATA_PATH, "r", encoding="utf-8") as clean_file:
                    earlier_fields = json.load(clean_file).get("field") or {}
                for bundle, entry in earlier_fields.items():
                    if isinstance(entry, dict) and {"bottom", "flipped"} <= set(entry):
                        previous[bundle] = {
                            "bottom": bool(entry["bottom"]),
                            "flipped": bool(entry["flipped"]),
                        }
            except (OSError, ValueError, AttributeError) as error:
                self.logger.warning("Could not read the last run's fields: %s", error)
        return previous

    def detect_missing_layout(self, bundle: str) -> Dict[str, Any]:
        """Load a field bundle and detect its layout.

        Returns:
            The layout, or ``{"reliable": False}`` if the bundle cannot be read.
        """
        try:
            env = self.game_service.unity_service.load_bundle(bundle)
        except (OSError, ValueError) as error:
            self.logger.warning("Could not load field %s: %s", bundle, error)
            return {"reliable": False}
        return self.game_service.detect_field_layout(env, bundle)

    def review_field(
        self, bundle: str, layout: Dict[str, Any]
    ) -> Dict[str, Any] | None:
        """Ask on the console how a field's board is laid out.

        The texture is opened in the system image viewer. An unreliable
        detection, when there is one, is offered as the default answer.

        Returns:
            The labelled layout, or None if the field should be left out.
        """
        guess = layout if "bottom" in layout else None
        try:
            self.game_service.unity_service.fetch_image(bundle, "fld").show()
        except (OSError, ValueError) as error:
            self.logger.warning("Could not show field %s: %s", bundle, error)

        def ask(question: str, options: Dict[str, Any], default: str | None) -> Any:
            hint = f" [Enter = {default}]" if default else ""
            while True:
                answer = input(f"{question}{hint}\n> ").strip() or default
                if answer in options:
                    return options[answer]

        print(f"\nField {bundle}")
        position = ask(
            "Where is the duel board (the zones) in this texture?\n"
            "[1] Top half\n[2] Bottom half\n[3] Neither, leave it out",
            {"1": False, "2": True, "3": None},
            None if guess is None else ("2" if guess["bottom"] else "1"),
        )
        if position is None:
            return None
        flipped = ask(
            "Is the board upside down (the opponent's side towards the "
            "texture's bottom edge)?\n[1] No\n[2] Yes",
            {"1": False, "2": True},
            None if guess is None else ("2" if guess["flipped"] else "1"),
        )
        return {"bottom": position, "flipped": flipped, "source": "manual"}

    def get_field_dataframe(self, data: Dict[str, Any]) -> DataFrame:
        """Build the fields export.

        Board rectangle columns hold the detected position of the near half
        of the duel mat as fractions of the texture (image coordinates, origin
        at the top-left), and are null when the layout was not detected.
        """
        entries = data["field"]
        fields = DataFrame(
            {
                "bottom": Series(
                    [entry["bottom"] for entry in entries.values()], dtype=bool
                ),
                "flipped": Series(
                    [entry["flipped"] for entry in entries.values()], dtype=bool
                ),
                "bundle": Series(list(entries.keys()), dtype=object),
            }
        )
        fields["display_name"] = self.get_item_names(
            data,
            [data.get("field_ids", {}).get(bundle) for bundle in fields["bundle"]],
            "fields",
        )
        fields["layout_source"] = Series(
            [entry.get("source", "previous") for entry in entries.values()],
            dtype=object,
        )
        for edge in BOARD_EDGES:
            fields[edge] = Series(
                [entry.get(edge) for entry in entries.values()], dtype="float64"
            )
        return fields

    def get_ids(self) -> None:
        """Extract and process game IDs from asset bundles."""
        ids = get_data_wrapper()

        self.logger.info("Getting AssetBundles data...")

        # self.game_service.get_dir_data("c7", True)

        game_roots = self.get_game_roots()

        all_dirs: List[AssetDirectory] = [
            (data_dir, is_streaming, game_path, ocg_only)
            for is_streaming, path, game_path, ocg_only in game_roots
            for _, dirs, _ in os.walk(path)
            for data_dir in dirs
            if data_dir != "root"
        ]

        self.processed = 0
        self.total_dirs = len(all_dirs)
        max_workers = min(NUM_THREADS, os.cpu_count() or 1, self.total_dirs or 1)
        self.logger.info(
            "Scanning %d asset directories with %d worker processes.",
            self.total_dirs,
            max_workers,
        )

        # Schedule directories individually so a slow directory cannot strand
        # an entire chunk on one worker. Merge in input order, preserving the
        # previous precedence for duplicate references regardless of timing.
        results = {}
        if all_dirs:
            with scan_executor(max_workers) as executor:
                futures = {
                    executor.submit(scan_directory, directory): index
                    for index, directory in enumerate(all_dirs)
                }
                for future in as_completed(futures):
                    index = futures[future]
                    try:
                        results[index] = future.result()
                    except Exception as error:
                        for pending in futures:
                            pending.cancel()
                        directory = all_dirs[index]
                        raise RuntimeError(
                            f"Failed scanning asset directory {directory}"
                        ) from error
                    self.processed += 1
                    self.logger.info(
                        "Asset directories completed: %d/%d (finished %s)",
                        self.processed,
                        self.total_dirs,
                        all_dirs[index][0],
                    )

        for index in range(len(all_dirs)):
            self.merge_data(ids, results[index])

        self.logger.info("Getting unity3d data...")

        unity3d_data = self.game_service.get_unity3d_data()

        ids.face.update(unity3d_data.face)
        ids.card_icon.update(unity3d_data.card_icon)

        self.logger.info("Saving ids...")

        with open("./etl/services/temp/ids.json", "w", encoding="utf-8") as outfile:
            json.dump(asdict(ids), outfile)

    def get_game_roots(self) -> List[AssetRoot]:
        """Return configured bundle roots and whether each is OCG-only."""
        game_roots = [
            (False, GAME_PATH, GAME_PATH, False),
            (True, STREAMING_PATH, GAME_PATH, False),
        ]
        if OCG_GAME_PATH and os.path.isdir(OCG_GAME_PATH):
            game_roots.extend(
                [
                    (False, OCG_GAME_PATH, OCG_GAME_PATH, True),
                    (True, OCG_STREAMING_PATH, OCG_GAME_PATH, True),
                ]
            )
        else:
            self.logger.warning(
                "OCG game path is missing or invalid; skipping OCG asset metadata extraction."
            )

        return game_roots

    def merge_data(self, ids: IdsData, result: IdsData) -> None:
        """Merge extracted data into the main data structure.

        Args:
            ids: Main ID collection to merge into.
            result: Data to merge.
        """
        ids.summon_animation.update(result.summon_animation)
        merge_music(ids.music, result.music)
        ids.card_id.update(result.card_id)
        ids.ocg_card_id.update(result.ocg_card_id)
        ids.sleeve.extend(result.sleeve)
        ids.ocg_sleeve.extend(result.ocg_sleeve)
        ids.sleeve_ids.update(result.sleeve_ids)
        ids.ocg_sleeve_ids.update(result.ocg_sleeve_ids)
        ids.item_names.update(result.item_names)
        merge_nested_dict_lists(ids, result)
        merge_nested_dicts(ids.deck_box, result.deck_box)
        merge_nested_dicts(ids.wallpaper, result.wallpaper)
        ids.field.extend(result.field)
        ids.field_ids.update(result.field_ids)
        ids.field_layout.update(result.field_layout)
        ids.card_data.update(result.card_data)
        ids.face.update(result.face)

    def add_suffix(self, names: List[str]) -> List[str]:
        """Add suffixes to duplicate names.

        Args:
            names: List of names to process.

        Returns:
            List of names with suffixes added for duplicates.
        """
        # Reverse the list to process from last to first
        reversed_names = list(reversed(names))
        name_counts: Dict[str, int] = {}
        updated_names = []

        for name in reversed_names:
            # Increment the count for this name
            if name in name_counts:
                name_counts[name] += 1
                updated_names.append(f"{name} (alt {name_counts[name] - 1})")
            else:
                name_counts[name] = 1
                updated_names.append(name)

        # Reverse the list back to the original order
        return list(reversed(updated_names))

    def remove_extra_suffix(self, cards: Dict[str, Any]) -> Dict[str, Any]:
        """Remove extra suffixes from card names.

        Args:
            cards: Dictionary of card data.

        Returns:
            Dictionary with cleaned card names.
        """
        # Create a new dictionary to store the updated keys
        updated_dict: Dict[str, Any] = {}

        # Iterate through the original dictionary
        for key, value in cards.items():
            # Check if the key contains '(alt 1)'
            if "(alt 1)" in key:
                # Remove '(alt 1)' from the key
                new_key = key.replace(" (alt 1)", "")

                # Check if the new key already exists in the updated dictionary
                if new_key not in cards:
                    # If it doesn't exist, add the new key with the original value
                    updated_dict[new_key] = value
                else:
                    # If it does exist, keep the original key and value
                    updated_dict[key] = value
            else:
                updated_dict[key] = value

        return updated_dict

    def get_card_data(self) -> None:
        """Extract and process card data from JSON files."""
        # Add alt art
        with open(
            "./etl/services/temp/card_name.bytes.dec.json", "r", encoding="utf-8"
        ) as names_json:
            names = self.add_suffix(json.load(names_json))

        with (
            open(
                "./etl/services/temp/card_prop.bytes.Card_IDs.dec.json",
                "r",
                encoding="utf-8",
            ) as props_json,
            open(
                "./etl/services/temp/card_desc.bytes.dec.json", "r", encoding="utf-8"
            ) as desc_json,
        ):
            id_names = {
                key: [value_b, value_c, value_d]
                for key, value_b, value_c, value_d in zip(
                    json.load(props_json),
                    json.load(desc_json),
                    names,
                    range(len(names)),
                )
            }

            # Cards in this range seem to be irrelevant duplicates of exising ones
            to_remove = [key for key in id_names if key in range(30000, 30100)]
            for key in to_remove:
                del id_names[key]

        with open("./etl/services/temp/ids.json", "r", encoding="utf-8") as ids_json:
            ids = json.load(ids_json)
            updated_card_id = self.remove_extra_suffix(
                {
                    id_names.get(int(key), key)[1]: [
                        value,
                        id_names.get(int(key), key)[0],
                        id_names.get(int(key), key)[2],
                    ]
                    for key, value, in ids["card_id"].items()
                }
            )

            updated_ocg_card_id = self.remove_extra_suffix(
                {
                    id_names.get(int(key), key)[1]: [
                        value,
                        id_names.get(int(key), key)[0],
                        id_names.get(int(key), key)[2],
                    ]
                    for key, value in ids["ocg_card_id"].items()
                }
            )

            ids["summon_card_names"] = {
                str(card_id): values[1] for card_id, values in id_names.items()
            }
            ids["card_names"] = updated_card_id
            ids["ocg_card_names"] = updated_ocg_card_id

            ids["legacy"] = {
                name: value[0] for name, value in ids["card_names"].items()
            }

            with open(
                "./etl/services/temp/data_dirty.json", "w", encoding="utf-8"
            ) as data_file:
                json.dump(ids, data_file)

    def write_data(self) -> None:
        """Write processed data to Parquet files and update version information."""
        with open("./etl/services/temp/data.json", "r", encoding="utf-8") as data_file:
            data = json.load(data_file)

            self.logger.info("Writing Sleeves...")
            sleeves = self.get_sleeve_dataframe(data, "sleeve", "sleeve_ids")
            sleeves.to_parquet("./data/sleeves.parquet")
            self.logger.info("Writing OCG Sleeves...")
            ocg_sleeves = self.get_sleeve_dataframe(
                data, "ocg_sleeve", "ocg_sleeve_ids"
            )
            ocg_sleeves.to_parquet("./data/sleeves_ocg.parquet")

            self.logger.info("Writing Cards...")
            cards = DataFrame()
            cards.insert(0, "name", data["card_names"].keys())
            cards.insert(
                0, "bundle", Series([value[0] for value in data["card_names"].values()])
            )
            cards.insert(
                0,
                "description",
                Series([value[1] for value in data["card_names"].values()]),
            )
            cards.insert(
                0,
                "data_index",
                Series([value[2] for value in data["card_names"].values()]),
            )
            cards.to_parquet("./data/cards.parquet")

            self.logger.info("Writing OCG Cards...")
            ocg_cards = DataFrame()
            ocg_cards.insert(0, "name", data["ocg_card_names"].keys())
            ocg_cards.insert(
                0,
                "bundle",
                Series([value[0] for value in data["ocg_card_names"].values()]),
            )
            ocg_cards.insert(
                0,
                "description",
                Series([value[1] for value in data["ocg_card_names"].values()]),
            )
            ocg_cards.insert(
                0,
                "data_index",
                Series([value[2] for value in data["ocg_card_names"].values()]),
            )
            ocg_cards.to_parquet("./data/cards_ocg.parquet")

            self.logger.info("Writing Fields...")
            self.get_field_dataframe(data).to_parquet(FIELDS_EXPORT_PATH)

            self.logger.info("Writing Wallpapers...")
            wallpapers = DataFrame()
            wallpapers.insert(0, "name", data["wallpaper"].keys())
            wallpapers.insert(
                0,
                "icon",
                Series([wallpaper["icon"] for wallpaper in data["wallpaper"].values()]),
            )
            wallpapers.insert(
                0,
                "back",
                Series([wallpaper["back"] for wallpaper in data["wallpaper"].values()]),
            )
            wallpapers.insert(
                0,
                "front",
                Series(
                    [wallpaper["front"] for wallpaper in data["wallpaper"].values()]
                ),
            )
            wallpapers["display_name"] = self.get_item_names(
                data, [1130000 + int(key) for key in data["wallpaper"]], "wallpapers"
            )
            wallpapers.to_parquet("./data/wallpapers.parquet")

            self.logger.info("Writing Card Faces...")
            faces = DataFrame()
            faces.insert(0, "key", data["face"].values())
            faces.insert(0, "name", data["face"].keys())
            faces.to_parquet("./data/faces.parquet")

            self.logger.info("Writing Deck Boxes...")
            boxes = DataFrame()
            boxes.insert(0, "name", data["deck_box"].keys())
            boxes.insert(
                0,
                "r_large",
                Series([deck_box["r_large"] for deck_box in data["deck_box"].values()]),
            )
            boxes.insert(
                0,
                "o_large",
                Series([deck_box["o_large"] for deck_box in data["deck_box"].values()]),
            )
            boxes.insert(
                0,
                "large",
                Series([deck_box["large"] for deck_box in data["deck_box"].values()]),
            )
            boxes.insert(
                0,
                "r_medium",
                Series(
                    [deck_box["r_medium"] for deck_box in data["deck_box"].values()]
                ),
            )
            boxes.insert(
                0,
                "o_medium",
                Series(
                    [deck_box["o_medium"] for deck_box in data["deck_box"].values()]
                ),
            )
            boxes.insert(
                0,
                "medium",
                Series([deck_box["medium"] for deck_box in data["deck_box"].values()]),
            )
            boxes.insert(
                0,
                "small",
                Series([deck_box["small"] for deck_box in data["deck_box"].values()]),
            )
            boxes["display_name"] = self.get_item_names(
                data, [1080000 + int(key) for key in data["deck_box"]], "deck boxes"
            )
            boxes.to_parquet("./data/deck_boxes.parquet")

            self.logger.info("Writing Icons...")
            icons = DataFrame()
            sorted_icons = self.game_service.unity_service.sort_icon_sizes(
                data["icon"].values(), ICON_SIZES
            )
            icons.insert(0, "small", Series([icon["small"] for icon in sorted_icons]))
            icons.insert(0, "medium", Series([icon["medium"] for icon in sorted_icons]))
            icons.insert(0, "large", Series([icon["large"] for icon in sorted_icons]))
            icons.insert(0, "name", data["icon"].keys())
            icons["display_name"] = self.get_item_names(
                data, data["icon"], "player icons"
            )
            icons.to_parquet("./data/icons.parquet")

            self.logger.info("Writing Card Metadata...")
            metadata = DataFrame()
            metadata.insert(0, "name", data["card_data"].keys())
            metadata.insert(0, "bundle", data["card_data"].values())
            metadata.to_parquet("./data/metadata.parquet")

            self.logger.info("Writing Coins...")
            coins = DataFrame()
            sorted_coins = self.game_service.unity_service.sort_icon_sizes(
                data["coin"].values(), COIN_SIZES
            )
            coins.insert(0, "small", Series([coin["small"] for coin in sorted_coins]))
            coins.insert(0, "medium", Series([coin["medium"] for coin in sorted_coins]))
            coins.insert(0, "large", Series([coin["large"] for coin in sorted_coins]))
            coins.insert(0, "name", data["coin"].keys())
            coins["display_name"] = self.get_item_names(data, data["coin"], "coins")
            coins.to_parquet("./data/coins.parquet")

            self.logger.info("Writing Card Icons...")
            card_icons = DataFrame()
            card_icons.insert(
                0,
                "height",
                Series([icon["height"] for icon in data["card_icon"].values()]),
            )
            card_icons.insert(
                0,
                "width",
                Series([icon["width"] for icon in data["card_icon"].values()]),
            )
            card_icons.insert(
                0, "y", Series([icon["y"] for icon in data["card_icon"].values()])
            )
            card_icons.insert(
                0, "x", Series([icon["x"] for icon in data["card_icon"].values()])
            )
            card_icons.insert(0, "name", data["card_icon"].keys())
            card_icons["display_name"] = Series(
                [get_card_icon_name(key) for key in data["card_icon"]], dtype="string"
            )
            card_icons.to_parquet("./data/card_icons.parquet")

            self.logger.info("Writing Summoning Animations...")
            cutin_dataframe(data).to_parquet(
                "./data/summon_animations.parquet", index=False
            )

            self.logger.info("Writing Music...")
            music_dataframe(data).to_parquet("./data/music.parquet", index=False)

            self.logger.info("Updating Version...")
            with open("./data/version.txt", "w", encoding="utf-8") as file:
                file.write(datetime.today().strftime("%Y-%m-%d"))

    def create_temp_folders(self) -> None:
        path = Path("./etl/services/temp/ids.json")
        path.parent.mkdir(parents=True, exist_ok=True)

    def get_sleeve_dataframe(
        self, data: Dict[str, Any], sleeve_key: str, id_key: str
    ) -> DataFrame:
        """Join bundle references to English names using hashed item IDs.

        Keep sleeves with missing translations, using null rather than inventing names.
        Older intermediate JSON without name metadata remains usable.
        """
        names = self.get_item_names(
            data,
            [data.get(id_key, {}).get(bundle) for bundle in data[sleeve_key]],
            f"{sleeve_key} bundles",
        )
        return DataFrame({"bundle": data[sleeve_key], "name": names})

    def get_item_names(
        self, data: Dict[str, Any], item_ids: Any, asset_type: str
    ) -> Series:
        """Resolve English names in row order, preserving missing translations as null."""
        names = []
        for item_id in item_ids:
            name = None
            if item_id is not None:
                item_key = f"{zlib.crc32(f'ID{item_id}'.encode('utf-8')):08x}"
                name = data.get("item_names", {}).get(item_key)
            names.append(name)
        missing = sum(name is None for name in names)
        if missing:
            self.logger.warning("Missing English names for %d %s", missing, asset_type)
        return Series(names, dtype="string")
