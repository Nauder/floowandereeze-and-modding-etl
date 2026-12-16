"""Service for handling Unity asset operations."""

from os.path import isfile, join
from typing import Any, Dict, List

from PIL import Image
from UnityPy import load as unity_load

from util import GAME_PATH, SortSizes, get_streaming_path

from .field_layout import FIELD_TEXTURE_PATTERN


class UnityService:
    """Service class for handling Unity asset operations."""

    def prepare_environment(
        self, miss: bool, bundle: str, game_path: str = GAME_PATH
    ) -> str:
        """Prepare the UnityPy environment path for a given bundle.

        Args:
            miss: Whether to use streaming assets path.
            bundle: Name of the asset bundle.
            game_path: LocalData path for the game version containing the bundle.

        Returns:
            Path to the Unity asset bundle.
        """
        return (
            join(
                get_streaming_path(game_path),
                bundle[:2],
                bundle,
            )
            if miss
            else join(game_path, bundle[:2], bundle)
        )

    def prepare_unity3d_environment(self) -> str:
        """Prepare the path to the Unity3D data file.

        Returns:
            Path to the Unity3D data file.
        """
        return join(GAME_PATH[:-23], "masterduel_Data", "data.unity3d")

    def load_bundle(self, bundle: str, game_path: str = GAME_PATH) -> Any:
        """Load a bundle from local data, falling back to StreamingAssets.

        Raises:
            FileNotFoundError: When the bundle exists in neither location.
        """
        for miss in (False, True):
            path = self.prepare_environment(miss, bundle, game_path)
            if isfile(path):
                return unity_load(path)
        raise FileNotFoundError(f"Bundle {bundle} not found in {game_path}")

    def fetch_image(
        self, bundle: str, img_type: str, miss: bool = False
    ) -> Image.Image:
        """Fetch an image from a Unity asset bundle.

        Args:
            bundle: Name of the asset bundle.
            img_type: Type of image to fetch; "fld" selects a field's near
                base-colour texture, anything else the first texture.
            miss: Whether to look in the StreamingAssets folder.

        Returns:
            PIL Image object representing the fetched image.

        Raises:
            FileNotFoundError: When neither location holds a matching texture.
        """
        env = unity_load(self.prepare_environment(miss, bundle))

        for obj in env.objects:
            if obj.type.name == "Texture2D":
                data = obj.read()

                if img_type == "fld":
                    found = bool(
                        FIELD_TEXTURE_PATTERN.search(
                            getattr(data, "m_Name", "").lower()
                        )
                    )
                else:
                    found = True

                if found:
                    img = data.image
                    img.convert("RGB")
                    img.name = "image.jpg"
                    return img

        if miss:
            raise FileNotFoundError(f"No {img_type} texture found in bundle {bundle}")
        return self.fetch_image(bundle, img_type, True)

    def sort_sprite_list(
        self, sprite_list: List[str], sizes: SortSizes
    ) -> Dict[str, str]:
        """Sort a list of sprites by image size.

        Args:
            sprite_list: List of sprite names to sort.
            sizes: Tuple of image sizes to sort by.

        Returns:
            Dictionary mapping size categories to sprite names.
        """
        sorted_sprites: Dict[str, str] = {}

        for sprite in sprite_list:
            sprite_art = self.fetch_image(sprite, "spt")

            match sprite_art.width:
                case sizes.small:
                    sorted_sprites["small"] = sprite
                case sizes.medium:
                    sorted_sprites["medium"] = sprite
                case sizes.large:
                    sorted_sprites["large"] = sprite
                case _:
                    print(f"Could not sort {sprite} of width {sprite_art.width}")

        if len(sorted_sprites) == 3:
            return sorted_sprites

        print(f"Failed to sort sprites: {sprite_list} => {sorted_sprites}")
        return {}

    def sort_icon_sizes(
        self, icons: List[List[str]], sizes: SortSizes
    ) -> List[Dict[str, str]]:
        """Sort multiple lists of icons by size.

        Args:
            icons: List of icon lists to sort.
            sizes: Tuple of image sizes to sort by.

        Returns:
            List of dictionaries mapping size categories to icon names.
        """
        return [self.sort_sprite_list(icon, sizes) for icon in icons]
