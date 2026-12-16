"""Service for handling game data extraction and processing."""

import os
import re
import logging
from time import monotonic
from typing import Any, Dict

import UnityPy

from util import (
    CARD_FACE_SIZE,
    GAME_PATH,
    IdsData,
    get_data_wrapper,
    get_streaming_path,
)

from .summon_animation import extract_cutin_metadata
from .unity_service import UnityService
from .decode_service import DecodeService


class GameService:
    """Service class for handling game data operations."""

    face_names: Dict[str, str] = {
        "card_frame00": "Normal",
        "card_frame01": "Effect",
        "card_frame02": "Ritual",
        "card_frame03": "Fusion",
        "card_frame07": "Spell",
        "card_frame08": "Trap",
        "card_frame09": "Token",
        "card_frame10": "Synchro",
        "card_frame12": "Xyz",
        "card_frame13": "Normal Pendulum",
        "card_frame14": "Effect Pendulum",
        "card_frame15": "Xyz Pendulum",
        "card_frame16": "Synchro Pendulum",
        "card_frame17": "Fusion Pendulum",
        "card_frame18": "Link",
        "card_frame19": "Ritual Pendulum",
    }

    def __init__(self) -> None:
        """Initialize the GameService with a UnityService instance."""
        self.logger = logging.getLogger("GameService")
        self.unity_service = UnityService()

    def get_dir_data(
        self,
        data_dir: str,
        is_streaming: bool,
        game_path: str = GAME_PATH,
        ocg_only: bool = False,
    ) -> IdsData:
        """Get data from a directory in the game files.

        Args:
            data_dir: Directory to extract data from.
            is_streaming: Whether to use streaming assets path.
            game_path: LocalData path for the game version being scanned.
            ocg_only: Whether to extract OCG cards, sleeves, and summon cut-ins.

        Returns:
            Extracted asset-bundle references.
        """
        ids = get_data_wrapper()
        root_path = get_streaming_path(game_path) if is_streaming else game_path
        source = "streaming" if is_streaming else "local"
        region = "OCG" if ocg_only else "global"
        last_progress = None
        for _, _, files in os.walk(os.path.join(root_path, data_dir)):
            for index, bundle in enumerate(files, start=1):
                now = monotonic()
                if last_progress is None or now - last_progress >= 5:
                    self.logger.info(
                        "Reading %s %s directory %s: bundle %d/%d (%s)",
                        region,
                        source,
                        data_dir,
                        index,
                        len(files),
                        bundle,
                    )
                    last_progress = now
                env = UnityPy.load(
                    self.unity_service.prepare_environment(
                        is_streaming, bundle, game_path
                    )
                )
                ids.summon_animation.update(
                    extract_cutin_metadata(env, bundle, is_streaming, ocg_only)
                )
                for key in env.container.keys():
                    if data_dir.lower() == "c7":
                        pass
                    if "card/images/illust/common/" in key and "_info" not in key:
                        if ocg_only:
                            self._parse_ocg_card(ids, env, bundle)
                        else:
                            self._parse_card(ids, env, bundle)

                    elif (
                        not ocg_only
                        and "card/images/illust/tcg/" in key
                        and "_info" not in key
                    ):
                        self._parse_card(ids, env, bundle)

                    elif (
                        ocg_only
                        and "card/images/illust/ocg/" in key
                        and "_info" not in key
                    ):
                        self._parse_ocg_card(ids, env, bundle)

                    elif not ocg_only and "images/profileicon/" in key:
                        self._parse_icon(ids, env, bundle)
                    elif "assets/resourcesassetbundle/protector/common/" in key:
                        if ocg_only:
                            self._parse_ocg_sleeve(ids, env, bundle)
                        else:
                            self._parse_sleeve(ids, env, bundle)

                    elif (
                        not ocg_only
                        and "assets/resourcesassetbundle/protector/tcg/" in key
                    ):
                        self._parse_sleeve(ids, env, bundle)

                    elif (
                        ocg_only and "assets/resourcesassetbundle/protector/ocg/" in key
                    ):
                        self._parse_ocg_sleeve(ids, env, bundle)
                    elif (
                        not ocg_only
                        and "assets/resourcesassetbundle/images/deckcase" in key
                    ):
                        self._parse_deck_box(ids, env, bundle)
                    elif not ocg_only and re.search(
                        re.compile(r"mat_0\d\d_near"), key.lower()
                    ):
                        self._parse_field(ids, env, bundle)
                    elif not ocg_only and "card/data" in key and "en-us/card_" in key:
                        self._parse_card_data_part(env, key.split("/")[-1], ids, bundle)
                    elif not ocg_only and key.lower().endswith(
                        "/texts/en-us/ids_item.bytes"
                    ):
                        self._parse_item_names(ids, env)
                    elif (
                        not ocg_only
                        and "assets/resourcesassetbundle/wallpaper/wallpaper" in key
                        and (
                            "wallpapericon" in key
                            or re.search(
                                re.compile(r"tcg/wallpaper\d\d\d\d_\d"), key.lower()
                            )
                        )
                    ):
                        self._parse_wallpaper(
                            ids, env, bundle, re.search(r"\d{4}", key).group(0)
                        )
                    elif (
                        not ocg_only
                        and "cointoss" in key.lower()
                        and ".fbx" not in key.lower()
                    ):
                        self._parse_coin(ids, env, bundle)

        return ids

    def get_unity3d_data(self) -> IdsData:
        """Get data from Unity3D files.

        Returns:
            Extracted Unity3D references.
        """
        ids = get_data_wrapper()
        env = UnityPy.load(self.unity_service.prepare_unity3d_environment())

        self.logger.info("Got env...")

        for obj in env.objects:
            if obj.type.name not in ("Texture2D", "SpriteAtlas"):
                continue

            try:
                data = obj.read()

                if (
                    hasattr(data, "m_Name")
                    and hasattr(data, "m_CompleteImageSize")
                    and data.m_CompleteImageSize == CARD_FACE_SIZE
                    and any(
                        face_name in data.m_Name for face_name in self.face_names.keys()
                    )
                ):
                    ids.face[self.face_names[data.m_Name]] = obj.path_id
                elif obj.type.name == "SpriteAtlas":
                    atlas = data
                    if atlas.m_Name != "CardSpriteAtlas":
                        continue

                    render_data_map = atlas.m_RenderDataMap
                    names = atlas.m_PackedSpriteNamesToIndex
                    for render_data, name in zip(render_data_map, names):
                        rect = render_data[1].textureRect
                        ids.card_icon[name] = {
                            "x": rect.x,
                            "y": 1024 - rect.y - rect.height,
                            "width": rect.width,
                            "height": rect.height,
                        }

            # Some objects can't be read, so skip them
            except ValueError:
                pass

        return ids

    def _parse_card(self, ids: IdsData, env: Any, bundle: str) -> None:
        """Parse card data from Unity environment.

        Args:
            ids: ID collection to store parsed data.
            env: Unity environment.
            bundle: Bundle name.
        """
        for obj in env.objects:
            if obj.type.name == "Texture2D":
                obj_data = obj.read()
                ids.card_id[obj_data.m_Name] = bundle

    def _parse_ocg_card(self, ids: IdsData, env: Any, bundle: str) -> None:
        """Parse OCG card data from Unity environment.

        Args:
            ids: ID collection to store parsed data.
            env: Unity environment.
            bundle: Bundle name.
        """
        for obj in env.objects:
            if obj.type.name == "Texture2D":
                obj_data = obj.read()
                ids.ocg_card_id[obj_data.m_Name] = bundle

    def _parse_icon(self, ids: IdsData, env: Any, bundle: str) -> None:
        """Parse icon data from Unity environment.

        Args:
            ids: ID collection to store parsed data.
            env: Unity environment.
            bundle: Bundle name.
        """
        for obj in env.objects:
            if obj.type.name == "Texture2D":
                obj_data = obj.read()
                ids.icon.setdefault(obj_data.m_Name[11:18], []).append(bundle)

    def _parse_sleeve(self, ids: IdsData, env: Any, bundle: str) -> None:
        """Parse sleeve data from Unity environment.

        Args:
            ids: ID collection to store parsed data.
            env: Unity environment.
            bundle: Bundle name.
        """
        for obj in env.objects:
            obj_data = obj.read()
            if obj.type.name == "Texture2D" and "ProtectorIcon" in obj_data.m_Name:
                ids.sleeve.append(bundle)
                match = re.match(r"ProtectorIcon(\d+)", obj_data.m_Name)
                if match:
                    ids.sleeve_ids[bundle] = match.group(1)

    def _parse_ocg_sleeve(self, ids: IdsData, env: Any, bundle: str) -> None:
        """Parse OCG sleeve data from Unity environment.

        Args:
            ids: ID collection to store parsed data.
            env: Unity environment.
            bundle: Bundle name.
        """
        for obj in env.objects:
            obj_data = obj.read()
            if obj.type.name == "Texture2D" and "ProtectorIcon" in obj_data.m_Name:
                ids.ocg_sleeve.append(bundle)
                match = re.match(r"ProtectorIcon(\d+)", obj_data.m_Name)
                if match:
                    ids.ocg_sleeve_ids[bundle] = match.group(1)

    def _parse_item_names(self, ids: IdsData, env: Any) -> None:
        """Extract English accessory names for joining to item IDs."""
        for obj in env.objects:
            if obj.type.name == "TextAsset":
                data = obj.read()
                if data.m_Name.upper() == "IDS_ITEM":
                    ids.item_names.update(
                        DecodeService.decode_item_names(
                            data.m_Script.encode("utf-8", "surrogateescape")
                        )
                    )

    def _parse_deck_box(self, ids: IdsData, env: Any, bundle: str) -> None:
        """Parse deck box data from Unity environment.

        Args:
            ids: ID collection to store parsed data.
            env: Unity environment.
            bundle: Bundle name.
        """
        for obj in env.objects:
            obj_data = obj.read()
            if "DeckCase" in obj_data.m_Name and obj.type.name == "Texture2D":
                deck_id = int("".join(ch for ch in obj_data.m_Name if ch.isdigit()))
                match [
                    "".join(ch for ch in obj_data.m_Name if not ch.isdigit()),
                    (obj_data.m_Width, obj_data.m_Height),
                ]:
                    case ["DeckCase", (256, 256)]:
                        image_type = "small"
                    case ["DeckCase_L", (256, 256)]:
                        image_type = "medium"
                    case ["DeckCase_L", (512, 512)]:
                        image_type = "large"
                    case ["DeckCase_L_reverse", (256, 256)]:
                        image_type = "r_medium"
                    case ["DeckCase_L_reverse", (512, 512)]:
                        image_type = "r_large"
                    case ["DeckCase_Open_L", (256, 256)]:
                        image_type = "o_medium"
                    case ["DeckCase_Open_L", (512, 512)]:
                        image_type = "o_large"
                    case _:
                        image_type = ""
                if deck_id not in ids.deck_box:
                    ids.deck_box[deck_id] = {}
                ids.deck_box[deck_id][image_type] = bundle

    def _parse_field(self, ids: IdsData, env: Any, bundle: str) -> None:
        """Parse field data from Unity environment.

        Args:
            ids: ID collection to store parsed data.
            env: Unity environment.
            bundle: Bundle name.
        """
        for obj in env.objects:
            obj_data = obj.read()
            if (
                hasattr(obj_data, "m_Name")
                and re.search(
                    re.compile(r"mat_0\d\d_01_basecolor_near"), obj_data.m_Name.lower()
                )
                and obj.type.name == "Texture2D"
            ):
                ids.field.append(bundle)
                field_number = re.match(r"mat_(\d+)_", obj_data.m_Name.lower())
                ids.field_ids[bundle] = str(1090000 + int(field_number.group(1)))

    def _parse_wallpaper(
        self, ids: IdsData, env: Any, bundle: str, wallpaper: str
    ) -> None:
        """Parse wallpaper data from Unity environment.

        Args:
            ids: ID collection to store parsed data.
            env: Unity environment.
            bundle: Bundle name.
            wallpaper: Wallpaper identifier.
        """
        for obj in env.objects:
            obj_data = obj.read()
            if obj.type.name == "Texture2D":
                if wallpaper not in ids.wallpaper:
                    ids.wallpaper[wallpaper] = {}
                if "Icon" in obj_data.m_Name:
                    ids.wallpaper[wallpaper]["icon"] = bundle
                elif "_1" in obj_data.m_Name:
                    ids.wallpaper[wallpaper]["front"] = bundle
                elif "_2" in obj_data.m_Name:
                    ids.wallpaper[wallpaper]["back"] = bundle

    def _parse_card_data_part(
        self, env: Any, part: str, ids: IdsData, bundle: str
    ) -> None:
        """Parse card data part from Unity environment.

        Args:
            env: Unity environment.
            part: Part identifier.
            ids: ID collection to store parsed data.
            bundle: Bundle name.
        """
        for obj in env.objects:
            data = obj.read()
            if obj.type.name == "TextAsset":
                with open(f"./etl/services/temp/{part}", "wb") as f:
                    f.write(data.m_Script.encode("utf-8", "surrogateescape"))
                ids.card_data[part] = bundle

    def _parse_coin(self, ids: IdsData, env: Any, bundle: str) -> None:
        """Parse coin data from Unity environment.

        Args:
            ids: ID collection to store parsed data.
            env: Unity environment.
            bundle: Bundle name.
        """
        for obj in env.objects:
            obj_data = obj.read()
            if (
                obj.type.name == "Texture2D"
                and "cointossicon" in obj_data.m_Name.lower()
            ):
                ids.coin.setdefault(
                    obj_data.m_Name[12:].lower().replace("_", ""), []
                ).append(bundle)
