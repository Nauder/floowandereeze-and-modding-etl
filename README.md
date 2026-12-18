# Floowandereeze & Modding ETL

[![Pylint](https://github.com/Nauder/floowandereeze-and-modding-etl/actions/workflows/pylint.yml/badge.svg)](https://github.com/Nauder/floowandereeze-and-modding-etl/actions/workflows/pylint.yml)
[![Black](https://github.com/Nauder/floowandereeze-and-modding-etl/actions/workflows/black.yml/badge.svg)](https://github.com/Nauder/floowandereeze-and-modding-etl/actions/workflows/black.yml)
[![Tests](https://github.com/Nauder/floowandereeze-and-modding-etl/actions/workflows/tests.yml/badge.svg)](https://github.com/Nauder/floowandereeze-and-modding-etl/actions/workflows/tests.yml)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)

![Python](https://img.shields.io/badge/python-3.8+-blue?logo=python&logoColor=white)
![UnityPy](https://img.shields.io/badge/UnityPy-1.20-orange?logo=unity&logoColor=white)
![pandas](https://img.shields.io/badge/pandas-latest-6554A8?logo=pandas&logoColor=white)

## Overview

This project is an **Extract, Transform, Load (ETL) pipeline** designed to extract metadata from the global version of
the Yu-Gi-Oh! Master Duel game via **reverse engineering**, transform it into a structured format, and store the results
in **Parquet files**, mainly to be used by the Floowandereeze & Modding tool.

This project **does not** extract the assets themselves (e.g. png files containing art of cards), it only gets the
references to the bundles containing the data, which can be used for modding.

## Features

- **Extracts** game metadata by reverse engineering Unity game files. The data currently extracted includes:
  - Card Arts.
  - Card Descriptions and Names (en-us versions).
  - Card Faces.
  - Card summoning cut-ins (Spine components, variants, and bundle references).
  - CARD_* Files (en-us versions).
  - Deck Boxes.
  - Fields, with their board layout detected from the 3D scene.
  - Music tracks (BGM), with their format and loop points.
  - Player Icons.
  - Sleeves, including English display names.
- **Transforms** raw game data into a structured format, and cleans bad data.
- **Loads** the processed data into Parquet files for efficient storage and querying.

## Table of Contents

- [Technologies Used](#technologies-used)
- [Installation](#installation)
- [Usage](#usage)
- [Field layout detection](#field-layout-detection)
- [Music](#music)
- [Testing](#testing)
- [Important Files Structure](#important-files-structure)
- [Configuration](#configuration)
- [CI/CD](#cicd)
- [License](#license)
- [Credits](#credits)

## Technologies Used

- [**Python**](https://www.python.org/) for scripting and data processing
- [**UnityPy**](https://github.com/K0lb3/UnityPy) for reverse engineering Unity assets
- [**pandas**](https://pandas.pydata.org/) for data manipulation
- [**PIL**](https://pypi.org/project/pillow/) for image manipulation

## Installation

### Prerequisites

Ensure you have the following installed:

- Python 3.8+
- pip package manager
- Yu-Gi-Oh! Master Duel, with the in-game download complete

### Steps

```sh
# Clone the repository
git clone https://github.com/Nauder/floowandereeze-and-modding-etl.git
cd floowandereeze-and-modding-etl

# Install dependencies
pip install -r requirements.txt
```

## Usage

### ETL from Game Data

Replace the empty string in `config.json` with your game path.

Run the extraction script to pull data from Unity game files:

```sh
python .\etl\main.py
```

Field layouts are detected automatically (see [Field layout detection](#field-layout-detection)). Fields that cannot
be detected keep their label from the previous run or the current `data/fields.parquet`; new ones are left out with a
warning. To label those by hand, run with `--review-fields` (or tick "Review undetected fields" in the GUI): the field
texture opens in your image viewer, and the console asks where the board is, offering any partial detection as the
default answer.

Finally, the data will be available as Parquet files inside the `data/` folder, as well as a `version.txt` file
containing the date of the last script run.

`sleeves.parquet` and `sleeves_ocg.parquet` contain `bundle` and `name` columns.
Names come from the global game's English `IDS_ITEM` text table, matched to sleeve
texture IDs. Missing translations are exported as null with a warning; their bundle
references remain available. Run extraction again to populate names in older output.

Player icons, deck boxes, fields, coins, wallpapers, and card icons also include `display_name`.
Their existing `name` columns retain numeric IDs or atlas sprite keys. Accessory
names use the English item table; untranslated items have null names and a warning.
Card icon labels are derived from recognized atlas symbols (attributes, monster
types, Spell/Trap icons, rarities, Link ratings/arrows, and limits), rather than
localized item text. Unrecognized future symbols receive null labels.

## Field layout detection

The Floowandereeze tool replaces a field by pasting an image over the duel board inside the field's
`Mat_XXX_01_BaseColor_near` texture, so it needs to know where the board is in that texture. Instead of asking someone
to look at each texture, the ETL reads the 3D scene shipped in the same bundle while scanning it:

1. Find the materials using the texture, and the static meshes drawn with them, placed in world space through their
   transform hierarchy.
2. Look down on the player's half of the board on a 0.5-unit grid and record, at each point, the texture coordinate
   visible there and how it changes across the board.
3. Keep the samples belonging to the board's single continuous image: same orientation, texel density and
   world-to-texture offset. Props, frames and pieces packed elsewhere in the texture atlas are ignored.
4. `bottom` is whether those samples are mostly in the texture's lower half; `flipped` is whether the board is
   stored rotated by 180 degrees. Fitting the mapping and projecting the near half of the mat gives the board
   rectangle, even where props hide part of the board.

A detection is used only when it is clear: at least half the board drawn with the texture, at least 35% as one
continuous image, a mat that fits inside the texture, and at least 75% agreement on orientation and position. Fields
that draw their board from repeated tiles, or with another texture, fall back to earlier labels or review.

`fields.parquet` columns:

| Column | Meaning |
|---|---|
| `bundle`, `display_name` | Field bundle and English name |
| `bottom`, `flipped` | Board in the texture's lower half; board stored rotated by 180 degrees |
| `layout_source` | `detected`, `previous` (an earlier label was kept) or `manual` (reviewed) |
| `board_left`, `board_top`, `board_right`, `board_bottom` | Detected near half of the mat, as fractions of the texture size (image coordinates, origin top-left); null unless `detected` |

The rectangle does not depend on the texture resolution, so it also covers 1024-pixel textures, which fixed pixel
crop areas do not.

## Music

Each background music track is a Unity `AudioClip` in its own bundle, under
`assets/resourcesassetbundle/sound/audioclip/bgm/`. The audio is an FMOD sound bank (FSB5) in the bundle's `.resource`
file. The ETL reads only the bank's header, never the audio, and writes one row per track to `data/music.parquet`:

| Column | Meaning |
|---|---|
| `bundle`, `name` | Bundle and clip name, such as `BGM_DUEL_EX_02_CLIMAX` |
| `category` | `duel`, `menu`, `solo` or `other` (mini-games and events) |
| `stage` | When a duel track plays: `normal`, `keycard`, `climax`, `phase_a`/`b`/`c` or `all`; null outside duels' sets |
| `track_set` | Name without the stage, shared by the tracks of one duel set (`duel_ex_02`, or `duel_01` for the `normal_01`, `keycard_01` and `climax_01` tracks) |
| `codec`, `sample_rate`, `channels`, `samples`, `duration` | Audio format; every current track is 48 kHz stereo Vorbis |
| `loop_start`, `loop_end` | Inclusive sample range the game repeats after the first play; null for tracks that do not loop |
| `source`, `asset_path`, `path_id` | Where the clip was found; the path ID is a decimal string |

Categories and stages come from the clip names, as the game has no English names for its music. The game does not
store the Vorbis setup header in the bank, so a replacement is easiest to write as an uncompressed PCM16 FSB5 bank with
its own loop chunk, with the clip's compression format, length and resource size updated to match.

## Card summoning animation metadata

`data/summon_animations.parquet` contains one row per card cut-in container asset,
including card ID/name (null for shared dependencies), installation and asset
region, source location, quality,
scale, component role, bundle, serialized file, object ID, and object name. Texture
dimensions, Spine version/animation names, atlas page names, and external CAB
references are included where available. Object IDs are decimal strings; array
fields are JSON strings. No animation payloads or image pixels are exported.

SD/HD profiles, multi-page textures, shared timeline components, and global/OCG
origins remain distinct. Missing names or unreadable payloads retain their references.
Universal summon effects and special-win animations are outside this dataset.
The committed global snapshot has 10,253 component rows for 518 cards.
Run the usual pipeline to refresh it; old intermediate files produce the same
schema with zero rows. Existing Parquet schemas remain unchanged.

## Testing

The project uses [pytest](https://docs.pytest.org/) for unit and integrity tests.

### Setup

Install the development dependencies (separate from the main pipeline requirements):

```sh
pip install -r requirements-dev.txt
```

### Running Tests

```sh
# Run all tests with verbose output
python -m pytest tests/ -v

# Or simply (pytest.ini configures testpaths = tests)
pytest
```

### Test Suites

| File | Coverage |
|---|---|
| `tests/test_util.py` | Utility functions (`chunkify`, `merge_nested_dicts`, etc.) |
| `tests/test_data_service.py` | `DataService` methods (data cleaning, merging, validation, field layout resolution) |
| `tests/test_field_layout.py` | Field board layout detection on synthetic scenes |
| `tests/test_music.py` | Music track discovery, FSB5 header parsing and export |
| `tests/test_parquet_integrity.py` | Schema and data integrity of the committed Parquet files in `data/` |

### Notes

- `conftest.py` adds `etl/` to `sys.path`, mirroring how `python etl/main.py` is run.
- The integrity tests (`test_parquet_integrity.py`) validate the `data/` Parquet files that are committed to the repository and require no game installation.
- Unit tests mock `GameService` and other I/O-heavy components, so no game path is needed.

## Important Files Structure

```txt
├── data/                 # Final Parquet files
├── etl/
│   ├── decode/           # Decoding logic
│   ├── services/         # Pipeline logic
│   ├── main.py           # Main script
│   └── util.py           # Utility functions
├── tests/                # pytest test suites
├── config.json           # Configurable parameters
├── requirements-dev.txt  # Development dependencies (pytest)
└── README.md             # This
```

The `data/` folder in the repository contains the game metadata as of it's last push, so if there was no game update
after the last push it should already be up to date.

## Configuration

Modify the values in `config.json`, the configurations are:

- **game_path** path to your Master Duel installation's user data, up to the 0000 folder.
- **ocg_game_path** path to the OCG Master Duel version's user data, up to the 0000 folder. If omitted or invalid,
OCG asset metadata extraction is skipped with a warning.
- **num_threads** maximum number of worker processes for extracting data (the existing
configuration name is retained). Workers are capped at the available CPU count.
Unity bundle parsing is CPU-intensive, so each worker runs in a separate process.
Directories are scheduled individually to keep workers busy; extraction still reads
every bundle. Both the CLI and GUI report bundle and directory progress.
- **excluded_sleeves** sleeve assets to be ignored when building the list of sleeves. The game names sleeve materials
the same way as animated sleeve frames, so they are removed manually.

The only mandatory configuration is the **game_path**, the rest come with default values that should be appropriate for
most cases.

## CI/CD

This project uses GitHub Actions for continuous integration and code quality checks:

- **Pylint**: Runs on every push and pull request to the main branch to ensure code quality and catch potential errors.
The check requires a minimum score of 9/10.
- **Black**: Runs on every push and pull request to the main branch to enforce consistent code formatting across the
project.
- **Tests**: Runs the full pytest suite on every push and pull request to the main branch.

The `etl/decode` folders code is excluded from checks, as it is external code and not maintained
in this repository.

## License

This project is licensed under the [GNU General Public License](LICENSE).

## Credits

- [Akintos](https://gist.github.com/akintos/04e2494c62184d2d4384078b0511673b)
and [Timelic](https://github.com/timelic/master-duel-chinese-translation-switch) for the decoding scripts.
