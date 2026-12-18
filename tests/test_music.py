"""Tests for music track discovery, FSB5 header parsing, and Parquet exports."""

# pylint: disable=missing-function-docstring

import struct
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from services.data_service import DataService
from services.music import (
    FLOAT_COLUMNS,
    INTEGER_COLUMNS,
    STRING_COLUMNS,
    extract_music_metadata,
    fsb5_header_size,
    merge_music,
    music_dataframe,
    music_identity,
    parse_fsb5,
)
from util import IdsData

PREFIX = "assets/resourcesassetbundle/sound/audioclip/bgm/"


def _fsb5(samples=96000, codec=15, frequency=9, stereo=True, chunks=(), version=1):
    """Build an FSB5 bank holding one sound, as the game's clips do."""
    chunk_bytes = b""
    for index, (kind, payload) in enumerate(chunks):
        more = int(index + 1 < len(chunks))
        chunk_bytes += struct.pack("<I", more | (len(payload) << 1) | (kind << 25))
        chunk_bytes += payload
    sample = int(bool(chunks)) | (frequency << 1) | (int(stereo) << 5) | (samples << 34)
    sample_header = struct.pack("<Q", sample) + chunk_bytes
    padding = b"\0" * (0x3C - 28 if version == 1 else 0x40 - 28)
    header = b"FSB5" + struct.pack(
        "<IIIIII", version, 1, len(sample_header), 0, 4, codec
    )
    return header + padding + sample_header + b"data"


def _loop(start, end):
    return (3, struct.pack("<II", start, end))


@pytest.mark.parametrize(
    "name,category,stage,track_set",
    [
        ("BGM_DUEL_NORMAL_01", "duel", "normal", "duel_01"),
        ("BGM_DUEL_KEYCARD_01", "duel", "keycard", "duel_01"),
        ("BGM_DUEL_CLIMAX_16", "duel", "climax", "duel_16"),
        ("BGM_DUEL_EX_02_CLIMAX", "duel", "climax", "duel_ex_02"),
        ("BGM_DUEL_DC01_KEYCARD", "duel", "keycard", "duel_dc01"),
        ("BGM_DUEL_F03_PHASE_C", "duel", "phase_c", "duel_f03"),
        ("BGM_DUEL_EX_06_ALL", "duel", "all", "duel_ex_06"),
        ("BGM_MENU_RETRO", "menu", None, "menu_retro"),
        ("BGM_SOLO_GATE078_01", "solo", None, "solo_gate078_01"),
        ("BGM_PLANET_RUN", "other", None, "planet_run"),
        ("BGM_DICERALLY", "other", None, "dicerally"),
    ],
)
def test_music_identity(name, category, stage, track_set):
    assert music_identity(name) == {
        "category": category,
        "stage": stage,
        "track_set": track_set,
    }


def test_parse_fsb5_with_loop():
    data = _fsb5(samples=7718730, chunks=[_loop(461158, 5529953), (5, b"\0" * 8)])
    assert parse_fsb5(data) == {
        "codec": "vorbis",
        "sample_rate": 48000,
        "channels": 2,
        "samples": 7718730,
        "loop_start": 461158,
        "loop_end": 5529953,
    }


def test_parse_fsb5_without_chunks():
    info = parse_fsb5(_fsb5(samples=44100, codec=2, frequency=8, stereo=False))
    assert info["codec"] == "pcm16"
    assert info["sample_rate"] == 44100
    assert info["channels"] == 1
    assert info["loop_start"] is None and info["loop_end"] is None


def test_parse_fsb5_frequency_and_channel_chunks():
    data = _fsb5(chunks=[(2, struct.pack("<I", 96000)), (1, bytes([4]))], version=0)
    info = parse_fsb5(data)
    assert info["sample_rate"] == 96000
    assert info["channels"] == 4


def test_header_size_covers_sample_headers():
    data = _fsb5(chunks=[_loop(1, 2)])
    assert fsb5_header_size(data) == len(data) - len(b"data")
    assert parse_fsb5(data[: fsb5_header_size(data)])["loop_end"] == 2


@pytest.mark.parametrize("data", [b"", b"OggS" + b"\0" * 40, _fsb5(version=7)])
def test_rejects_other_formats(data):
    with pytest.raises(ValueError):
        parse_fsb5(data)


def _env(asset_path, clip, kind="AudioClip"):
    obj = SimpleNamespace(
        type=SimpleNamespace(name=kind),
        path_id=-8575729918468316518,
        read=MagicMock(return_value=clip),
    )
    return SimpleNamespace(container={asset_path: SimpleNamespace(deref=lambda: obj)})


def _clip(data, name="BGM_DUEL_EX_02_CLIMAX"):
    return SimpleNamespace(
        m_Name=name,
        m_Length=2.0,
        m_Frequency=48000,
        m_Channels=2,
        m_AudioData=data,
    )


def test_extract_music_metadata():
    data = _fsb5(chunks=[_loop(10, 95999)])
    env = _env(PREFIX + "bgm_duel_ex_02_climax.wav", _clip(data))
    records = extract_music_metadata(env, "614a4c0c", False)
    assert records == {
        "614a4c0c": {
            "bundle": "614a4c0c",
            "source": "local",
            "asset_path": PREFIX + "bgm_duel_ex_02_climax.wav",
            "name": "BGM_DUEL_EX_02_CLIMAX",
            "path_id": "-8575729918468316518",
            "duration": 2.0,
            "sample_rate": 48000,
            "channels": 2,
            "category": "duel",
            "stage": "climax",
            "track_set": "duel_ex_02",
            "codec": "vorbis",
            "samples": 96000,
            "loop_start": 10,
            "loop_end": 95999,
        }
    }


def test_streamed_clip_reads_only_headers():
    data = _fsb5(chunks=[_loop(10, 95999)]) + b"\0" * 100000
    clip = _clip(None)
    clip.m_Resource = SimpleNamespace(
        m_Source="archive:/CAB-x/CAB-x.resource", m_Offset=0, m_Size=len(data)
    )
    clip.object_reader = SimpleNamespace(assets_file=None)
    reads = []

    def get_resource_data(_source, _assets_file, offset, size):
        reads.append(size)
        return data[offset : offset + size]

    env = _env(PREFIX + "bgm_menu_01.wav", clip)
    with patch("services.music.get_resource_data", side_effect=get_resource_data):
        record = extract_music_metadata(env, "ba0463c3", False)["ba0463c3"]
    assert record["loop_end"] == 95999
    assert max(reads) < 200


def test_unreadable_audio_keeps_reference():
    env = _env(PREFIX + "bgm_solo_01.wav", _clip(b"garbage", name="BGM_SOLO_01"))
    record = extract_music_metadata(env, "691a43ad", True)["691a43ad"]
    assert record["source"] == "streaming"
    assert record["name"] == "BGM_SOLO_01"
    assert record["category"] == "solo"
    assert "loop_start" not in record


def test_unreadable_clip_named_from_path():
    env = _env(PREFIX + "bgm_menu_02.wav", None)
    env.container[PREFIX + "bgm_menu_02.wav"].deref().read.side_effect = ValueError
    record = extract_music_metadata(env, "230d3279", False)["230d3279"]
    assert record["name"] == "BGM_MENU_02"
    assert record["category"] == "menu"


def test_ignores_sound_effects_and_other_objects():
    clip = _clip(_fsb5())
    assert not extract_music_metadata(
        _env("assets/resourcesassetbundle/sound/audioclip/se_duel/se_x.wav", clip),
        "00000000",
        False,
    )
    assert not extract_music_metadata(
        _env(PREFIX + "bgm_menu_01.wav", clip, kind="AssetBundle"), "00000000", False
    )


def test_merge_prefers_local_copy():
    music = {"a": {"source": "local", "name": "A"}}
    merge_music(music, {"a": {"source": "streaming", "name": "A"}})
    assert music["a"]["source"] == "local"
    merge_music(music, {"b": {"source": "streaming"}})
    merge_music(music, {"b": {"source": "local"}})
    assert music["b"]["source"] == "local"


def test_data_service_merges_music():
    ids, result = IdsData(), IdsData()
    result.music["a"] = {"source": "local", "name": "A"}
    with patch("services.data_service.GameService"):
        DataService().merge_data(ids, result)
    assert ids.music == result.music


def test_dataframe_types_and_order():
    env = _env(PREFIX + "bgm_duel_ex_02_climax.wav", _clip(_fsb5(chunks=[_loop(1, 2)])))
    music = extract_music_metadata(env, "614a4c0c", False)
    music["0cd09b89"] = {"bundle": "0cd09b89", "name": "BGM_DUEL_NORMAL_01"}
    frame = music_dataframe({"music": music})
    assert list(frame.columns) == list(STRING_COLUMNS + INTEGER_COLUMNS + FLOAT_COLUMNS)
    assert list(frame["name"]) == ["BGM_DUEL_EX_02_CLIMAX", "BGM_DUEL_NORMAL_01"]
    assert frame["loop_end"].dtype == "Int64"
    assert pd.isna(frame.loc[1, "loop_end"])


def test_empty_or_old_intermediate():
    frame = music_dataframe({})
    assert frame.empty
    assert list(frame.columns) == list(STRING_COLUMNS + INTEGER_COLUMNS + FLOAT_COLUMNS)
