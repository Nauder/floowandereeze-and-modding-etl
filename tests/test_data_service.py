"""Tests for DataService methods."""

# pylint: disable=missing-class-docstring,missing-function-docstring,redefined-outer-name,duplicate-code

import json
import zlib
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from pandas import DataFrame, read_parquet
import pytest

from services.data_service import DataService
from util import IdsData


@pytest.fixture
def data_service():
    """DataService instance with GameService dependency mocked out."""
    with patch("services.data_service.GameService"):
        svc = DataService()
    # Configure sort_sprite_list to return a valid 3-size mapping by default
    svc.game_service.unity_service.sort_sprite_list.return_value = {
        "small": "s",
        "medium": "m",
        "large": "l",
    }
    return svc


class TestGameRoots:
    def test_missing_ocg_path_warns_and_returns_only_global_roots(
        self, data_service, caplog
    ):
        with patch("services.data_service.OCG_GAME_PATH", ""):
            roots = data_service.get_game_roots()

        assert len(roots) == 2
        assert all(not root[3] for root in roots)
        assert "skipping OCG asset metadata extraction" in caplog.text

    def test_invalid_ocg_path_warns_and_returns_only_global_roots(
        self, data_service, caplog
    ):
        with (
            patch("services.data_service.OCG_GAME_PATH", "missing"),
            patch("services.data_service.os.path.isdir", return_value=False),
        ):
            roots = data_service.get_game_roots()

        assert len(roots) == 2
        assert "skipping OCG asset metadata extraction" in caplog.text

    def test_valid_ocg_path_adds_ocg_only_roots(self, data_service, tmp_path):
        ocg_path = str(tmp_path)
        streaming_path = str(tmp_path / "StreamingAssets" / "AssetBundle")
        with (
            patch("services.data_service.OCG_GAME_PATH", ocg_path),
            patch("services.data_service.OCG_STREAMING_PATH", streaming_path),
        ):
            roots = data_service.get_game_roots()

        assert roots[-2:] == [
            (False, ocg_path, ocg_path, True),
            (True, streaming_path, ocg_path, True),
        ]


def test_scan_progress_counts_completed_directories_and_resets(
    data_service, tmp_path, monkeypatch, caplog
):
    """Repeated GUI runs report fresh totals and exclude the skipped root folder."""
    monkeypatch.chdir(tmp_path)
    data_service.create_temp_folders()
    data_service.game_service.get_dir_data.side_effect = lambda *_: IdsData()
    data_service.game_service.get_unity3d_data.return_value = IdsData()
    with (
        patch.object(
            data_service,
            "get_game_roots",
            return_value=[(False, "game", "game", False)],
        ),
        patch(
            "services.data_service.os.walk",
            return_value=[("game", ["aa", "bb", "root"], [])],
        ),
        patch("services.data_service.NUM_THREADS", 2),
        patch("services.data_service.scan_executor", ThreadPoolExecutor),
        patch("services.data_service.scan_directory", side_effect=lambda _: IdsData()),
        caplog.at_level("INFO", logger="DataService"),
    ):
        for _ in range(2):
            data_service.get_ids()
            assert data_service.processed == 2
            assert data_service.total_dirs == 2
    assert caplog.text.count("Asset directories completed: 1/2") == 2
    assert caplog.text.count("Asset directories completed: 2/2") == 2


def test_scan_merges_in_input_order_even_when_results_finish_out_of_order(
    data_service, tmp_path, monkeypatch
):
    """Process scheduling must not change which duplicate reference wins."""
    monkeypatch.chdir(tmp_path)
    data_service.create_temp_folders()
    data_service.game_service.get_unity3d_data.return_value = IdsData()
    with (
        patch.object(
            data_service,
            "get_game_roots",
            return_value=[(False, "game", "game", False)],
        ),
        patch(
            "services.data_service.os.walk",
            return_value=[("game", ["aa", "bb"], [])],
        ),
        patch("services.data_service.scan_executor", ThreadPoolExecutor),
        patch(
            "services.data_service.scan_directory",
            side_effect=lambda directory: IdsData(card_id={"duplicate": directory[0]}),
        ),
        patch(
            "services.data_service.as_completed",
            side_effect=lambda futures: reversed(list(futures)),
        ),
    ):
        data_service.get_ids()
    ids = json.loads((tmp_path / "etl/services/temp/ids.json").read_text())
    assert ids["card_id"] == {"duplicate": "bb"}


def test_scan_failure_keeps_previous_ids(data_service, tmp_path, monkeypatch):
    """A worker error must reach the GUI without publishing incomplete results."""
    monkeypatch.chdir(tmp_path)
    data_service.create_temp_folders()
    ids_path = tmp_path / "etl/services/temp/ids.json"
    ids_path.write_text("previous results")
    with (
        patch.object(
            data_service,
            "get_game_roots",
            return_value=[(False, "game", "game", False)],
        ),
        patch("services.data_service.os.walk", return_value=[("game", ["aa"], [])]),
        patch("services.data_service.scan_executor", ThreadPoolExecutor),
        patch(
            "services.data_service.scan_directory", side_effect=ValueError("bad bundle")
        ),
        pytest.raises(RuntimeError, match="Failed scanning asset directory") as error,
    ):
        data_service.get_ids()
    assert isinstance(error.value.__cause__, ValueError)
    assert ids_path.read_text() == "previous results"


class TestAddSuffix:
    def test_no_duplicates_unchanged(self, data_service):
        assert data_service.add_suffix(["Alpha", "Beta", "Gamma"]) == [
            "Alpha",
            "Beta",
            "Gamma",
        ]

    def test_single_duplicate_last_keeps_base_name(self, data_service):
        # Processing happens in reverse: last occurrence retains base name
        result = data_service.add_suffix(["Dark Magician", "Dark Magician"])
        assert result == ["Dark Magician (alt 1)", "Dark Magician"]

    def test_triple_duplicate_numbered_in_reverse(self, data_service):
        result = data_service.add_suffix(["Blue-Eyes", "Blue-Eyes", "Blue-Eyes"])
        assert result == ["Blue-Eyes (alt 2)", "Blue-Eyes (alt 1)", "Blue-Eyes"]

    def test_empty_list(self, data_service):
        assert data_service.add_suffix([]) == []

    def test_preserves_length(self, data_service):
        names = ["A", "B", "A", "C", "B"]
        assert len(data_service.add_suffix(names)) == 5

    def test_interleaved_duplicates(self, data_service):
        # Only the last occurrence of each name gets the clean name
        result = data_service.add_suffix(["X", "Y", "X"])
        assert result == ["X (alt 1)", "Y", "X"]

    def test_suffixed_names_do_not_collide(self, data_service):
        names = ["Card", "Card", "Card"]
        result = data_service.add_suffix(names)
        assert len(set(result)) == 3


class TestRemoveExtraSuffix:
    def test_removes_alt1_when_base_absent(self, data_service):
        result = data_service.remove_extra_suffix({"Dark Magician (alt 1)": "bundle_a"})
        assert "Dark Magician" in result
        assert "Dark Magician (alt 1)" not in result

    def test_keeps_alt1_when_base_present(self, data_service):
        cards = {"Dark Magician": "bundle_a", "Dark Magician (alt 1)": "bundle_b"}
        result = data_service.remove_extra_suffix(cards)
        assert "Dark Magician (alt 1)" in result
        assert "Dark Magician" in result

    def test_no_alt1_unchanged(self, data_service):
        cards = {"Alpha": "bundle1", "Beta": "bundle2"}
        assert data_service.remove_extra_suffix(cards) == cards

    def test_empty_dict(self, data_service):
        assert data_service.remove_extra_suffix({}) == {}

    def test_alt2_and_higher_preserved(self, data_service):
        cards = {"X": "a", "X (alt 2)": "b"}
        result = data_service.remove_extra_suffix(cards)
        assert "X (alt 2)" in result

    def test_value_preserved_on_rename(self, data_service):
        cards = {"Card (alt 1)": ["bundle_id", "desc", 42]}
        result = data_service.remove_extra_suffix(cards)
        assert result["Card"] == ["bundle_id", "desc", 42]


class TestMergeData:
    def _wrapper(self, **overrides):
        return IdsData(**overrides)

    def test_merges_card_ids(self, data_service):
        ids = self._wrapper(card_id={"a": 1})
        data_service.merge_data(ids, self._wrapper(card_id={"b": 2}))
        assert ids.card_id == {"a": 1, "b": 2}

    def test_merges_ocg_card_ids(self, data_service):
        ids = self._wrapper(ocg_card_id={"a": 1})
        data_service.merge_data(ids, self._wrapper(ocg_card_id={"b": 2}))
        assert ids.ocg_card_id == {"a": 1, "b": 2}

    def test_extends_sleeve_list(self, data_service):
        ids = self._wrapper(sleeve=["s1"])
        data_service.merge_data(ids, self._wrapper(sleeve=["s2"]))
        assert ids.sleeve == ["s1", "s2"]

    def test_extends_ocg_sleeve_list(self, data_service):
        ids = self._wrapper(ocg_sleeve=["s1"])
        data_service.merge_data(ids, self._wrapper(ocg_sleeve=["s2"]))
        assert ids.ocg_sleeve == ["s1", "s2"]

    def test_merges_sleeve_name_metadata(self, data_service):
        ids = self._wrapper(sleeve_ids={"s1": "1070001"})
        data_service.merge_data(
            ids,
            self._wrapper(
                sleeve_ids={"s2": "1070002"},
                ocg_sleeve_ids={"s3": "1070002"},
                item_names={"hash": "Sleeve name"},
            ),
        )
        assert ids.sleeve_ids == {"s1": "1070001", "s2": "1070002"}
        assert ids.ocg_sleeve_ids == {"s3": "1070002"}
        assert ids.item_names == {"hash": "Sleeve name"}

    def test_extends_field_list(self, data_service):
        ids = self._wrapper(field=["f1"], field_ids={"f1": "1090001"})
        data_service.merge_data(
            ids, self._wrapper(field=["f2"], field_ids={"f2": "1090002"})
        )
        assert ids.field == ["f1", "f2"]
        assert ids.field_ids == {"f1": "1090001", "f2": "1090002"}

    def test_merges_coin_lists(self, data_service):
        ids = self._wrapper(coin={"1": ["bundle_a"]})
        data_service.merge_data(
            ids, self._wrapper(coin={"1": ["bundle_a", "bundle_b"]})
        )
        assert ids.coin["1"] == ["bundle_a", "bundle_b"]

    def test_merges_card_data(self, data_service):
        ids = self._wrapper(card_data={"part_a": "bundle_1"})
        data_service.merge_data(ids, self._wrapper(card_data={"part_b": "bundle_2"}))
        assert ids.card_data == {"part_a": "bundle_1", "part_b": "bundle_2"}

    def test_merges_face_data(self, data_service):
        ids = self._wrapper(face={"Normal": {"key": 0}})
        data_service.merge_data(ids, self._wrapper(face={"Effect": {"key": 1}}))
        assert "Normal" in ids.face
        assert "Effect" in ids.face

    def test_icon_deduplication_via_nested_dict_lists(self, data_service):
        ids = self._wrapper(icon={"100": ["bundle_a"]})
        data_service.merge_data(
            ids, self._wrapper(icon={"100": ["bundle_a", "bundle_b"]})
        )
        assert ids.icon["100"].count("bundle_a") == 1
        assert "bundle_b" in ids.icon["100"]


class TestCleanData:
    """Tests for data validation rules applied in clean_data()."""

    def _make_dirty_data(self, **overrides):
        base = {
            "icon": {},
            "coin": {},
            "deck_box": {},
            "sleeve": [],
            "wallpaper": {},
            "field": [],
        }
        base.update(overrides)
        return base

    def _run_clean(self, data_service, dirty_data):
        """Run clean_data with mocked file I/O, return the saved data dict."""
        with (
            patch("builtins.open"),
            patch("json.load", return_value=dirty_data),
            patch("json.dump") as mock_dump,
            patch("services.data_service.isfile", return_value=False),
        ):
            data_service.clean_data()
        return mock_dump.call_args[0][0]

    def test_removes_icon_with_fewer_than_3_bundles(self, data_service):
        dirty = self._make_dirty_data(icon={"123": ["a", "b"], "456": ["a", "b", "c"]})
        result = self._run_clean(data_service, dirty)
        assert "123" not in result["icon"]
        assert "456" in result["icon"]

    def test_removes_icon_with_non_numeric_id(self, data_service):
        dirty = self._make_dirty_data(
            icon={"abc": ["a", "b", "c"], "789": ["a", "b", "c"]}
        )
        result = self._run_clean(data_service, dirty)
        assert "abc" not in result["icon"]
        assert "789" in result["icon"]

    def test_removes_icon_when_sort_returns_wrong_size(self, data_service):
        # Simulate sort_sprite_list returning incomplete mapping
        data_service.game_service.unity_service.sort_sprite_list.return_value = {
            "small": "s",
            "medium": "m",
        }
        dirty = self._make_dirty_data(icon={"100": ["a", "b", "c"]})
        result = self._run_clean(data_service, dirty)
        assert "100" not in result["icon"]

    def test_removes_coin_that_does_not_match_icon_structure(self, data_service):
        dirty = self._make_dirty_data(
            coin={
                "123": ["a", "b", "c"],
                "abc": ["a", "b", "c"],
                "456": ["a", "b"],
            }
        )
        result = self._run_clean(data_service, dirty)
        assert set(result["coin"]) == {"123"}

    def test_removes_deck_box_with_missing_size_keys(self, data_service):
        valid_keys = {
            "large",
            "o_large",
            "r_large",
            "o_medium",
            "r_medium",
            "medium",
            "small",
        }
        dirty = self._make_dirty_data(
            deck_box={
                "1": {k: f"b_{k}" for k in valid_keys},
                "2": {"large": "b", "small": "b"},  # missing keys
            }
        )
        result = self._run_clean(data_service, dirty)
        assert "1" in result["deck_box"]
        assert "2" not in result["deck_box"]

    def test_removes_deck_box_with_non_numeric_id(self, data_service):
        valid_keys = {
            "large",
            "o_large",
            "r_large",
            "o_medium",
            "r_medium",
            "medium",
            "small",
        }
        dirty = self._make_dirty_data(deck_box={"xyz": {k: "b" for k in valid_keys}})
        result = self._run_clean(data_service, dirty)
        assert "xyz" not in result["deck_box"]

    def test_removes_excluded_sleeves(self, data_service):
        with patch("services.data_service.EXCLUDED_SLEEVES", ["bad_sleeve"]):
            dirty = self._make_dirty_data(sleeve=["good_sleeve", "bad_sleeve"])
            result = self._run_clean(data_service, dirty)
        assert "good_sleeve" in result["sleeve"]
        assert "bad_sleeve" not in result["sleeve"]

    def test_removes_wallpaper_without_3_files(self, data_service):
        dirty = self._make_dirty_data(
            wallpaper={
                "wp1": {"icon": "i", "front": "f", "back": "b"},  # valid
                "wp2": {"icon": "i", "front": "f"},  # missing back
            }
        )
        result = self._run_clean(data_service, dirty)
        assert "wp1" in result["wallpaper"]
        assert "wp2" not in result["wallpaper"]

    def test_field_labels_preserved_from_previous_run(self, data_service):
        existing_clean = {"field": {"bundle_x": {"bottom": True, "flipped": False}}}
        dirty = self._make_dirty_data(
            field=["bundle_x"], field_layout={"bundle_x": {"reliable": False}}
        )

        with (
            patch("builtins.open"),
            patch("json.load", side_effect=[dirty, existing_clean]),
            patch("json.dump") as mock_dump,
            patch(
                "services.data_service.isfile",
                side_effect=lambda path: path.endswith("data.json"),
            ),
        ):
            data_service.clean_data()

        result = mock_dump.call_args[0][0]
        assert result["field"] == {
            "bundle_x": {"bottom": True, "flipped": False, "source": "previous"}
        }


def _layout(bottom=False, flipped=True, reliable=True):
    return {
        "bottom": bottom,
        "flipped": flipped,
        "reliable": reliable,
        "board_left": 0.0,
        "board_top": 0.15,
        "board_right": 1.0,
        "board_bottom": 0.5,
    }


class TestResolveFields:
    """Field layouts come from detection, then earlier labels, then review."""

    @pytest.fixture(autouse=True)
    def _in_tmp(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        (tmp_path / "data").mkdir()
        (tmp_path / "etl/services/temp").mkdir(parents=True)

    def _write_previous_export(self, rows):
        DataFrame(rows).to_parquet("./data/fields.parquet")

    def test_reliable_detection_is_used_with_rectangle(self, data_service):
        data = {"field": ["a"], "field_layout": {"a": _layout()}}
        assert data_service.resolve_fields(data) == {
            "a": {
                "bottom": False,
                "flipped": True,
                "source": "detected",
                "board_left": 0.0,
                "board_top": 0.15,
                "board_right": 1.0,
                "board_bottom": 0.5,
            }
        }

    def test_unreliable_detection_falls_back_to_previous_export(self, data_service):
        self._write_previous_export([{"bottom": True, "flipped": False, "bundle": "a"}])
        data = {"field": ["a"], "field_layout": {"a": _layout(reliable=False)}}
        assert data_service.resolve_fields(data) == {
            "a": {"bottom": True, "flipped": False, "source": "previous"}
        }

    def test_previous_run_overrides_older_export(self, data_service):
        self._write_previous_export([{"bottom": True, "flipped": False, "bundle": "a"}])
        with open("./etl/services/temp/data.json", "w", encoding="utf-8") as file:
            json.dump({"field": {"a": {"bottom": False, "flipped": True}}}, file)
        data = {"field": ["a"], "field_layout": {"a": {"reliable": False}}}
        assert data_service.resolve_fields(data)["a"]["flipped"] is True

    def test_unknown_field_is_left_out_with_warning(self, data_service, caplog):
        data = {"field": ["a"], "field_layout": {"a": _layout(reliable=False)}}
        with caplog.at_level("WARNING", logger="DataService"):
            assert data_service.resolve_fields(data) == {}
        assert "left out" in caplog.text and "a" in caplog.text

    def test_detection_disagreeing_with_earlier_label_is_reported(
        self, data_service, caplog
    ):
        self._write_previous_export([{"bottom": True, "flipped": False, "bundle": "a"}])
        data = {"field": ["a"], "field_layout": {"a": _layout()}}
        with caplog.at_level("WARNING", logger="DataService"):
            result = data_service.resolve_fields(data)
        assert result["a"]["source"] == "detected"
        assert "replaces the earlier" in caplog.text

    def test_missing_layout_is_detected_from_bundle(self, data_service):
        """Intermediate files from before detection still get layouts."""
        data_service.game_service.detect_field_layout.return_value = _layout()
        data = {"field": ["a"]}
        result = data_service.resolve_fields(data)
        data_service.game_service.unity_service.load_bundle.assert_called_once_with("a")
        assert result["a"]["source"] == "detected"
        assert data["field_layout"]["a"]["reliable"] is True

    def test_unreadable_bundle_is_not_fatal(self, data_service):
        data_service.game_service.unity_service.load_bundle.side_effect = (
            FileNotFoundError("gone")
        )
        assert data_service.resolve_fields({"field": ["a"]}) == {}

    def test_review_offers_detection_as_default(self, data_service, monkeypatch):
        answers = iter(["", ""])
        monkeypatch.setattr("builtins.input", lambda _prompt: next(answers))
        data = {
            "field": ["a"],
            "field_layout": {"a": _layout(bottom=True, flipped=False, reliable=False)},
        }
        assert data_service.resolve_fields(data, review_fields=True) == {
            "a": {"bottom": True, "flipped": False, "source": "manual"}
        }

    def test_review_can_leave_field_out(self, data_service, monkeypatch):
        monkeypatch.setattr("builtins.input", lambda _prompt: "3")
        data = {"field": ["a"], "field_layout": {"a": {"reliable": False}}}
        assert data_service.resolve_fields(data, review_fields=True) == {}

    def test_duplicate_bundles_resolve_once(self, data_service):
        data = {"field": ["a", "a"], "field_layout": {"a": _layout()}}
        assert list(data_service.resolve_fields(data)) == ["a"]

    def test_export_columns(self, data_service):
        data = {
            "field": {
                "a": data_service.resolve_fields(
                    {"field": ["a"], "field_layout": {"a": _layout()}}
                )["a"],
                "b": {"bottom": True, "flipped": False, "source": "previous"},
            },
            "item_names": {},
        }
        frame = data_service.get_field_dataframe(data)
        assert list(frame.columns) == [
            "bottom",
            "flipped",
            "bundle",
            "display_name",
            "layout_source",
            "board_left",
            "board_top",
            "board_right",
            "board_bottom",
        ]
        assert frame["layout_source"].tolist() == ["detected", "previous"]
        assert frame.loc[0, "board_top"] == 0.15
        assert frame["board_top"].isna().tolist() == [False, True]


class TestWriteData:  # pylint: disable=too-few-public-methods
    def test_real_game_item_hash(self, data_service):
        # Captured from the English IDS_ITEM table and ProtectorIcon1072008_2.
        data = {
            "sleeve": ["003bf3c7"],
            "sleeve_ids": {"003bf3c7": "1072008"},
            "item_names": {"a98dfbef": "Yummy"},
        }
        sleeves = data_service.get_sleeve_dataframe(data, "sleeve", "sleeve_ids")
        assert sleeves.iloc[0].to_dict() == {"bundle": "003bf3c7", "name": "Yummy"}

    def test_writes_coins_like_icons(self, data_service, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        data_path = tmp_path / "etl" / "services" / "temp"
        data_path.mkdir(parents=True)
        (tmp_path / "data").mkdir()

        def sort_asset_sizes(asset_lists, _sizes):
            return [
                {
                    "large": asset_list[0],
                    "medium": asset_list[1],
                    "small": asset_list[2],
                }
                for asset_list in asset_lists
            ]

        data_service.game_service.unity_service.sort_icon_sizes.side_effect = (
            sort_asset_sizes
        )
        deck_box = {
            key: f"deck_box_{key}"
            for key in (
                "small",
                "medium",
                "o_medium",
                "r_medium",
                "large",
                "o_large",
                "r_large",
            )
        }
        data = {
            "sleeve": ["sleeve_bundle"],
            "ocg_sleeve": ["ocg_sleeve_bundle"],
            "sleeve_ids": {"sleeve_bundle": "1070001"},
            "ocg_sleeve_ids": {"ocg_sleeve_bundle": "1070001"},
            "item_names": {f"{zlib.crc32(b'ID1070001'):08x}": "Blue-Eyes White Dragon"},
            "card_names": {"Card": ["card_bundle", "description", 0]},
            "ocg_card_names": {"OCG Card": ["ocg_card_bundle", "ocg description", 1]},
            "field": {"field_bundle": {"bottom": False, "flipped": False}},
            "wallpaper": {
                "0001": {
                    "icon": "wallpaper_icon",
                    "front": "wallpaper_front",
                    "back": "wallpaper_back",
                }
            },
            "face": {"Normal": 1},
            "deck_box": {"1": deck_box},
            "icon": {"100": ["icon_large", "icon_medium", "icon_small"]},
            "card_data": {"card_name.bytes": "metadata_bundle"},
            "coin": {"200": ["coin_large", "coin_medium", "coin_small"]},
            "card_icon": {"card_icon": {"x": 0, "y": 0, "width": 1, "height": 1}},
        }
        data["field_ids"] = {"field_bundle": "1090011"}
        for item_id, label in {
            "1090011": "The Desolate Temple",
            "1080001": "Duelist Card Case Red",
            "1130001": "Blue-Eyes Alternative White Dragon",
            "100": "Player Icon",
            "200": "Coin",
        }.items():
            data["item_names"][f"{zlib.crc32(f'ID{item_id}'.encode()):08x}"] = label
        with open(data_path / "data.json", "w", encoding="utf-8") as data_file:
            json.dump(data, data_file)

        data_service.write_data()

        ocg_sleeves = read_parquet(tmp_path / "data" / "sleeves_ocg.parquet")
        assert list(ocg_sleeves.columns) == ["bundle", "name"]
        assert ocg_sleeves["bundle"].tolist() == ["ocg_sleeve_bundle"]
        assert ocg_sleeves["name"].tolist() == ["Blue-Eyes White Dragon"]
        sleeves = read_parquet(tmp_path / "data" / "sleeves.parquet")
        assert sleeves.iloc[0].to_dict() == {
            "bundle": "sleeve_bundle",
            "name": "Blue-Eyes White Dragon",
        }

        ocg_cards = read_parquet(tmp_path / "data" / "cards_ocg.parquet")
        assert list(ocg_cards.columns) == [
            "data_index",
            "description",
            "bundle",
            "name",
        ]
        assert ocg_cards.iloc[0].to_dict() == {
            "data_index": 1,
            "description": "ocg description",
            "bundle": "ocg_card_bundle",
            "name": "OCG Card",
        }

        coins = read_parquet(tmp_path / "data" / "coins.parquet")
        assert list(coins.columns) == [
            "name",
            "large",
            "medium",
            "small",
            "display_name",
        ]
        assert coins.iloc[0].to_dict() == {
            "name": "200",
            "large": "coin_large",
            "medium": "coin_medium",
            "small": "coin_small",
            "display_name": "Coin",
        }
        for filename, expected in [
            ("icons", "Player Icon"),
            ("deck_boxes", "Duelist Card Case Red"),
            ("fields", "The Desolate Temple"),
            ("wallpapers", "Blue-Eyes Alternative White Dragon"),
        ]:
            frame = read_parquet(tmp_path / "data" / f"{filename}.parquet")
            assert frame.loc[0, "display_name"] == expected
        wallpapers = read_parquet(tmp_path / "data" / "wallpapers.parquet")
        assert wallpapers.iloc[0].to_dict() == {
            "front": "wallpaper_front",
            "back": "wallpaper_back",
            "icon": "wallpaper_icon",
            "name": "0001",
            "display_name": "Blue-Eyes Alternative White Dragon",
        }

    def test_missing_names_preserve_bundle_order(self, data_service, caplog):
        data = {
            "sleeve": ["unknown", "known", "old"],
            "sleeve_ids": {"unknown": "1079999", "known": "1070001"},
            "item_names": {f"{zlib.crc32(b'ID1070001'):08x}": "Blue-Eyes"},
        }
        sleeves = data_service.get_sleeve_dataframe(data, "sleeve", "sleeve_ids")
        assert sleeves["bundle"].tolist() == data["sleeve"]
        assert sleeves["name"].isna().tolist() == [True, False, True]
        assert sleeves.loc[1, "name"] == "Blue-Eyes"
        assert "Missing English names for 2 sleeve bundles" in caplog.text

    def test_item_names_keep_missing_entries_and_duplicates(self, data_service):
        names = data_service.get_item_names(
            {"item_names": {"c87857d0": "Rescue Rabbit"}},
            [1000001, None, "9999999", "1000001"],
            "items",
        )
        assert names.isna().tolist() == [False, True, True, False]
        assert names.iloc[0] == names.iloc[3] == "Rescue Rabbit"
