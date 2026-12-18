"""Metadata for background music tracks, without exporting audio payloads.

Every music track is a Unity ``AudioClip`` in its own bundle, under
``assets/resourcesassetbundle/sound/audioclip/bgm/``. The clip's audio is an
FMOD sound bank (FSB5) stored in the bundle's ``.resource`` file, so only the
bank header is read: it holds the codec, sample rate, channels, length and
the loop points the game uses to repeat the track.
"""

import logging
import re
import struct
from typing import Any, Dict, Optional

from pandas import DataFrame, Series
from UnityPy.helpers.ResourceReader import get_resource_data

BGM_PATH = re.compile(
    r"^assets/resourcesassetbundle/sound/audioclip/bgm/(?P<file>[^/]+)$",
    re.IGNORECASE,
)
# Music shared by many scenes; anything else (mini-games, quizzes) is "other".
CATEGORIES = ("duel", "menu", "solo")
# Duel music changes with the state of the duel: "normal" at first, "keycard"
# and "climax" as it heats up. Some sets use phases instead, or one track.
STAGES = ("normal", "keycard", "climax", "phase_a", "phase_b", "phase_c", "all")

FSB5_MAGIC = b"FSB5"
FSB5_HEADER = struct.Struct("<4sIIIIII")
FSB5_HEADER_SIZES = {0: 0x40, 1: 0x3C}
FSB5_FREQUENCIES = {
    1: 8000,
    2: 11000,
    3: 11025,
    4: 16000,
    5: 22050,
    6: 24000,
    7: 32000,
    8: 44100,
    9: 48000,
}
FSB5_CHANNELS = (1, 2, 6, 8)
FSB5_CHUNK_CHANNELS = 1
FSB5_CHUNK_FREQUENCY = 2
FSB5_CHUNK_LOOP = 3
FSB5_CODECS = {
    1: "pcm8",
    2: "pcm16",
    3: "pcm24",
    4: "pcm32",
    5: "pcmfloat",
    6: "gcadpcm",
    7: "imaadpcm",
    8: "vag",
    9: "hevag",
    10: "xma",
    11: "mpeg",
    12: "celt",
    13: "at9",
    14: "xwma",
    15: "vorbis",
    16: "fadpcm",
    17: "opus",
}

STRING_COLUMNS = (
    "bundle",
    "name",
    "category",
    "stage",
    "track_set",
    "codec",
    "source",
    "asset_path",
    "path_id",
)
INTEGER_COLUMNS = ("sample_rate", "channels", "samples", "loop_start", "loop_end")
FLOAT_COLUMNS = ("duration",)


def music_identity(name: str) -> Dict[str, Optional[str]]:
    """Classify a track from its clip name, such as ``BGM_DUEL_EX_02_CLIMAX``.

    ``track_set`` is the name without its stage, so the normal, keycard and
    climax tracks that play in the same duel share it.
    """
    tokens = name.lower().split("_")
    if tokens and tokens[0] == "bgm":
        tokens = tokens[1:]
    stage = None
    for index, token in enumerate(tokens):
        if token == "phase" and index + 1 < len(tokens):
            candidate = f"phase_{tokens[index + 1]}"
            remove = [index, index + 1]
        else:
            candidate = token
            remove = [index]
        if candidate in STAGES and index > 0:
            stage = candidate
            tokens = [t for i, t in enumerate(tokens) if i not in remove]
            break
    category = tokens[0] if tokens and tokens[0] in CATEGORIES else "other"
    return {
        "category": category,
        "stage": stage,
        "track_set": "_".join(tokens) or None,
    }


def fsb5_header_size(data: bytes) -> int:
    """Bytes needed to read the bank and sample headers, from its first bytes."""
    if len(data) < FSB5_HEADER.size or data[:4] != FSB5_MAGIC:
        raise ValueError("Not an FSB5 sound bank")
    _, version, _, sample_headers, *_ = FSB5_HEADER.unpack_from(data)
    if version not in FSB5_HEADER_SIZES:
        raise ValueError(f"Unsupported FSB5 version {version}")
    return FSB5_HEADER_SIZES[version] + sample_headers


def parse_fsb5(data: bytes) -> Dict[str, Any]:
    """Read the first sound of an FSB5 bank.

    Args:
        data: The bank, or at least its first ``fsb5_header_size`` bytes.

    Returns:
        Codec, sample rate, channels, sample count, and the inclusive loop
        start and end samples (``None`` when the sound does not loop).
    """
    size = fsb5_header_size(data)
    if len(data) < size:
        raise ValueError("Truncated FSB5 header")
    _, version, sounds, _, _, _, mode = FSB5_HEADER.unpack_from(data)
    if sounds < 1:
        raise ValueError("FSB5 bank has no sounds")
    offset = FSB5_HEADER_SIZES[version]
    (sample,) = struct.unpack_from("<Q", data, offset)
    offset += 8
    info = {
        "codec": FSB5_CODECS.get(mode, f"unknown_{mode}"),
        "sample_rate": FSB5_FREQUENCIES.get((sample >> 1) & 0xF),
        "channels": FSB5_CHANNELS[(sample >> 5) & 0x3],
        "samples": (sample >> 34) & 0x3FFFFFFF,
        "loop_start": None,
        "loop_end": None,
    }
    has_chunk = sample & 1
    while has_chunk:
        (chunk,) = struct.unpack_from("<I", data, offset)
        offset += 4
        has_chunk = chunk & 1
        chunk_size = (chunk >> 1) & 0xFFFFFF
        chunk_type = (chunk >> 25) & 0x7F
        if chunk_type == FSB5_CHUNK_LOOP:
            info["loop_start"], info["loop_end"] = struct.unpack_from(
                "<II", data, offset
            )
        elif chunk_type == FSB5_CHUNK_FREQUENCY:
            (info["sample_rate"],) = struct.unpack_from("<I", data, offset)
        elif chunk_type == FSB5_CHUNK_CHANNELS:
            info["channels"] = data[offset]
        offset += chunk_size
    return info


def read_clip_header(clip: Any) -> bytes:
    """Read only the FSB5 headers of a clip, not its audio."""
    if clip.m_AudioData:
        return bytes(clip.m_AudioData)
    resource = clip.m_Resource

    def read(size: int) -> bytes:
        return bytes(
            get_resource_data(
                resource.m_Source,
                clip.object_reader.assets_file,
                resource.m_Offset,
                min(size, resource.m_Size),
            )
        )

    return read(fsb5_header_size(read(FSB5_HEADER.size)))


def extract_music_metadata(
    env: Any, bundle: str, is_streaming: bool
) -> Dict[str, Dict[str, Any]]:
    """Find the music tracks in a loaded bundle, keyed by bundle.

    A track whose audio cannot be read keeps its reference, without the audio
    columns, so a format change does not hide it.
    """
    records = {}
    logger = logging.getLogger(__name__)
    for asset_path, pointer in env.container.items():
        if not BGM_PATH.match(asset_path):
            continue
        record = {
            "bundle": bundle,
            "source": "streaming" if is_streaming else "local",
            "asset_path": asset_path,
        }
        try:
            obj = pointer.deref()
            if obj.type.name != "AudioClip":
                continue
            clip = obj.read()
            record.update(
                name=clip.m_Name,
                path_id=str(obj.path_id),
                duration=clip.m_Length,
                sample_rate=clip.m_Frequency,
                channels=clip.m_Channels,
                **music_identity(clip.m_Name),
            )
            record.update(parse_fsb5(read_clip_header(clip)))
        except (ValueError, TypeError, AttributeError, KeyError, struct.error) as error:
            logger.warning("Incomplete music metadata for %s: %s", asset_path, error)
            record.setdefault(
                "name", asset_path.rsplit("/", 1)[-1].rsplit(".", 1)[0].upper()
            )
            for key, value in music_identity(record["name"]).items():
                record.setdefault(key, value)
        records[bundle] = record
    return records


def merge_music(
    music: Dict[str, Dict[str, Any]], result: Dict[str, Dict[str, Any]]
) -> None:
    """Merge tracks, preferring the downloaded copy that the game loads."""
    for bundle, record in result.items():
        if bundle not in music or record.get("source") == "local":
            music[bundle] = record


def music_dataframe(data: Dict[str, Any]) -> DataFrame:
    """Export stable, typed columns even for older intermediates or empty scans.

    Path IDs are decimal strings: Unity IDs can exceed JavaScript's safe
    integer range. Loop points are inclusive sample indices.
    """
    records = sorted(data.get("music", {}).values(), key=lambda row: row["name"])
    frame = DataFrame(records, columns=STRING_COLUMNS + INTEGER_COLUMNS + FLOAT_COLUMNS)
    for column in STRING_COLUMNS:
        frame[column] = Series(frame[column], dtype="string")
    for column in INTEGER_COLUMNS:
        frame[column] = Series(frame[column], dtype="Int64")
    for column in FLOAT_COLUMNS:
        frame[column] = Series(frame[column], dtype="float64")
    return frame
