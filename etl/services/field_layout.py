"""Detect how a field's duel board is laid out in its near base-colour texture.

The Floowandereeze tool replaces a field by pasting an image over the board
area of ``Mat_XXX_01_BaseColor_near``. It needs to know whether the board sits
in the top or bottom half of that texture (``bottom``) and whether it is stored
rotated by 180 degrees (``flipped``).

Instead of asking someone to look at each texture, this module reads the 3D
scene shipped in the same bundle: the meshes drawn with that texture are
placed in world space and sampled from above over the player's half of the
board. Each sample reports which texture coordinate is visible there and how
that coordinate changes when moving across the board, which gives the board's
position and orientation in the texture directly.
"""

from dataclasses import asdict, dataclass
import logging
import re
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np

logger = logging.getLogger(__name__)

FIELD_TEXTURE_PATTERN = re.compile(r"mat_(\d{3})_01_basecolor_near")

# The player's half of the duel board in world units. The board is centred on
# the origin with the near side along negative Z; every field checked so far
# draws its playing surface inside this area, close to Y = 0.
BOARD_X = (-30.0, 30.0)
BOARD_Z = (-23.0, -0.5)
BOARD_HEIGHT = (-2.0, 2.0)
SAMPLE_STEP = 0.5
# The near half of the duel mat itself: the area the replacement image covers.
# At the usual texel density this is 2048 x 712 pixels, the same size as the
# crop presets of the Floowandereeze tool.
MAT_X = (-31.6, 31.6)
MAT_Z = (-22.0, 0.0)
# A mat projecting further than this outside the texture is not a real board.
MAT_MARGIN = 0.02
# Triangles must face up (cosine of their tilt from horizontal).
MIN_FLATNESS = 0.9

# Samples within this relative distance of the board's texel density count
# as part of the duel mat.
DENSITY_BIN = 0.05
DENSITY_TOLERANCE = 0.12
# Samples whose world-to-texture offset is this close (in texture units) to the
# most common one are drawn from the same continuous board image.
OFFSET_TOLERANCE = 0.02

# Detections below these thresholds are reported, but not trusted.
MIN_COVERAGE = 0.5
MIN_BOARD_COVERAGE = 0.35
MIN_AGREEMENT = 0.75

ROTATION_0 = "rotation_0"
ROTATION_180 = "rotation_180"
UNSUPPORTED = "unsupported"


@dataclass
class FieldLayout:  # pylint: disable=too-many-instance-attributes
    """Where a field's board is drawn in its near base-colour texture.

    ``coverage`` is the share of the player's half of the board drawn with the
    texture, ``board_coverage`` the share drawn as one continuous image, and
    ``mat_in_texture`` whether the whole mat fits inside the texture. The
    rectangle is where the near half of the mat lands in the texture: edges
    are fractions of the texture size in image coordinates (origin at the
    top-left corner), so they apply at any texture resolution.
    """

    bottom: bool
    flipped: bool
    coverage: float
    board_coverage: float
    mat_in_texture: bool
    orientation_agreement: float
    position_agreement: float
    board_left: float
    board_top: float
    board_right: float
    board_bottom: float
    texture_width: int = 0
    texture_height: int = 0

    @property
    def reliable(self) -> bool:
        """Whether the board was seen clearly enough to use without review."""
        return (
            self.coverage >= MIN_COVERAGE
            and self.board_coverage >= MIN_BOARD_COVERAGE
            and self.mat_in_texture
            and self.orientation_agreement >= MIN_AGREEMENT
            and self.position_agreement >= MIN_AGREEMENT
        )

    def to_dict(self) -> Dict[str, Any]:
        """Return a JSON-serialisable representation, including reliability."""
        data = asdict(self)
        data["reliable"] = self.reliable
        return data


@dataclass
class Surface:
    """A mesh drawn with the field texture, already placed in world space."""

    vertices: np.ndarray  # (N, 3) world positions
    uvs: np.ndarray  # (N, 2) texture coordinates (Unity: V points up)
    triangles: np.ndarray  # (M, 3) vertex indices


def _sample_grid() -> Tuple[np.ndarray, np.ndarray]:
    xs = np.arange(BOARD_X[0] + SAMPLE_STEP / 2, BOARD_X[1], SAMPLE_STEP)
    zs = np.arange(BOARD_Z[0] + SAMPLE_STEP / 2, BOARD_Z[1], SAMPLE_STEP)
    return xs, zs


def _orientation(jacobian: np.ndarray) -> str:
    """Classify a d(u, v)/d(x, z) matrix as an upright, 180 degree or other map."""
    du_dx, du_dz = jacobian[0]
    dv_dx, dv_dz = jacobian[1]
    # Along-board axes must dominate, otherwise the board is rotated 90
    # degrees in the texture, which the replacement tool cannot handle.
    if abs(du_dx) <= abs(du_dz) or abs(dv_dz) <= abs(dv_dx):
        return UNSUPPORTED
    if du_dx > 0 and dv_dz > 0:
        return ROTATION_0
    if du_dx < 0 and dv_dz < 0:
        return ROTATION_180
    return UNSUPPORTED  # mirrored


@dataclass
class BoardSamples:
    """What is visible from above at each sample point that hit a surface."""

    position: np.ndarray  # (K, 2) world X and Z of each sample
    uv: np.ndarray  # (K, 2) texture coordinates, wrapped into [0, 1)
    orientation: np.ndarray  # (K,) orientation class per sample
    jacobian: np.ndarray  # (K, 2, 2) d(u, v) / d(x, z) at each sample
    total: int  # samples in the grid, hit or not

    @property
    def density(self) -> np.ndarray:
        """Texture units per world unit at each sample."""
        return np.sqrt(np.abs(np.linalg.det(self.jacobian)))


def sample_board(  # pylint: disable=too-many-locals
    surfaces: Iterable[Surface],
) -> BoardSamples:
    """Look down on the player's half of the board and record what is visible."""
    xs, zs = _sample_grid()
    grid_x, grid_z = np.meshgrid(xs, zs, indexing="xy")
    best_height = np.full(grid_x.shape, -np.inf)
    best_uv = np.zeros(grid_x.shape + (2,))
    best_orientation = np.full(grid_x.shape, "", dtype=object)
    best_jacobian = np.zeros(grid_x.shape + (2, 2))

    for surface in surfaces:
        vertices = np.asarray(surface.vertices, dtype=float)
        uvs = np.asarray(surface.uvs, dtype=float)
        triangles = np.asarray(surface.triangles, dtype=int).reshape(-1, 3)
        if triangles.size == 0 or len(uvs) != len(vertices):
            continue
        corners = vertices[triangles]  # (M, 3, 3)
        edge_a = corners[:, 1] - corners[:, 0]
        edge_b = corners[:, 2] - corners[:, 0]
        normals = np.cross(edge_a, edge_b)
        lengths = np.linalg.norm(normals, axis=1)
        with np.errstate(invalid="ignore", divide="ignore"):
            flatness = np.abs(normals[:, 1]) / lengths
        keep = (
            (lengths > 1e-9)
            & (flatness >= MIN_FLATNESS)
            & (corners[:, :, 1].min(axis=1) >= BOARD_HEIGHT[0])
            & (corners[:, :, 1].max(axis=1) <= BOARD_HEIGHT[1])
            & (corners[:, :, 0].max(axis=1) >= BOARD_X[0])
            & (corners[:, :, 0].min(axis=1) <= BOARD_X[1])
            & (corners[:, :, 2].max(axis=1) >= BOARD_Z[0])
            & (corners[:, :, 2].min(axis=1) <= BOARD_Z[1])
        )
        for index in np.flatnonzero(keep):
            _rasterise(
                corners[index],
                uvs[triangles[index]],
                xs,
                zs,
                grid_x,
                grid_z,
                best_height,
                best_uv,
                best_orientation,
                best_jacobian,
            )

    hit = np.isfinite(best_height)
    return BoardSamples(
        position=np.column_stack([grid_x[hit], grid_z[hit]]),
        uv=best_uv[hit],
        orientation=best_orientation[hit].astype(str),
        jacobian=best_jacobian[hit],
        total=grid_x.size,
    )


def _rasterise(  # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
    corners: np.ndarray,
    uv: np.ndarray,
    xs: np.ndarray,
    zs: np.ndarray,
    grid_x: np.ndarray,
    grid_z: np.ndarray,
    best_height: np.ndarray,
    best_uv: np.ndarray,
    best_orientation: np.ndarray,
    best_jacobian: np.ndarray,
) -> None:
    """Write one triangle's visible texture coordinates into the sample grid."""
    p0, p1, p2 = corners[:, [0, 2]]
    denom = (p1[1] - p2[1]) * (p0[0] - p2[0]) + (p2[0] - p1[0]) * (p0[1] - p2[1])
    if abs(denom) < 1e-12:
        return
    first_x, last_x = np.searchsorted(xs, [corners[:, 0].min(), corners[:, 0].max()])
    first_z, last_z = np.searchsorted(zs, [corners[:, 2].min(), corners[:, 2].max()])
    if first_x >= last_x or first_z >= last_z:
        return
    window = (slice(first_z, last_z), slice(first_x, last_x))
    px, pz = grid_x[window], grid_z[window]
    w0 = ((p1[1] - p2[1]) * (px - p2[0]) + (p2[0] - p1[0]) * (pz - p2[1])) / denom
    w1 = ((p2[1] - p0[1]) * (px - p2[0]) + (p0[0] - p2[0]) * (pz - p2[1])) / denom
    w2 = 1 - w0 - w1
    eps = -1e-9
    inside = (w0 >= eps) & (w1 >= eps) & (w2 >= eps)
    if not inside.any():
        return
    height = w0 * corners[0, 1] + w1 * corners[1, 1] + w2 * corners[2, 1]
    better = inside & (height > best_height[window])
    if not better.any():
        return

    # Texture coordinates repeat; keep the triangle's own tile so a triangle
    # crossing a tile boundary interpolates continuously.
    uv = uv - np.floor(uv.mean(axis=0))
    jacobian = np.column_stack([uv[1] - uv[0], uv[2] - uv[0]]) @ np.linalg.inv(
        np.column_stack([p1 - p0, p2 - p0])
    )
    sample_uv = (
        w0[..., None] * uv[0] + w1[..., None] * uv[1] + w2[..., None] * uv[2]
    ) % 1.0

    best_height[window] = np.where(better, height, best_height[window])
    best_uv[window] = np.where(better[..., None], sample_uv, best_uv[window])
    best_orientation[window] = np.where(
        better, _orientation(jacobian), best_orientation[window]
    )
    best_jacobian[window] = np.where(
        better[..., None, None], jacobian, best_jacobian[window]
    )


def _dominant_density(density: np.ndarray) -> float:
    """Most common texel density, found as the mode of a log-scale histogram."""
    logs = np.log(density[density > 0])
    if logs.size == 0:
        return 0.0
    bins = np.arange(logs.min(), logs.max() + 2 * DENSITY_BIN, DENSITY_BIN)
    counts, edges = np.histogram(logs, bins=bins)
    peak = int(np.argmax(counts))
    return float(np.exp((edges[peak] + edges[peak + 1]) / 2))


def _continuous_board(samples: BoardSamples, oriented: np.ndarray) -> np.ndarray:
    """Select samples that belong to the board's one continuous texture mapping."""
    density = _dominant_density(samples.density[oriented])
    same_scale = oriented & (
        np.abs(samples.density - density) <= DENSITY_TOLERANCE * density
    )
    if not same_scale.any():
        return oriented

    jacobian = np.median(samples.jacobian[same_scale], axis=0)
    offsets = samples.uv - samples.position @ jacobian.T
    # Offsets wrap with the texture, so vote on the unit torus.
    offsets %= 1.0
    cells = np.floor(offsets[same_scale] / OFFSET_TOLERANCE).astype(int)
    keys, counts = np.unique(cells, axis=0, return_counts=True)
    centre = (keys[np.argmax(counts)] + 0.5) * OFFSET_TOLERANCE
    distance = np.abs(offsets - centre)
    distance = np.minimum(distance, 1.0 - distance)
    board = same_scale & np.all(distance <= OFFSET_TOLERANCE, axis=1)
    return board if board.any() else same_scale


def _mat_rectangle(
    samples: BoardSamples, board: np.ndarray
) -> Tuple[Tuple[float, float, float, float], bool]:
    """Project the mat's near half through the board's texture mapping.

    Fitting the mapping and projecting the whole mat gives the full rectangle
    even where props hide part of the board from above.

    Returns:
        Left, top, right and bottom edges in image coordinates, clipped to
        [0, 1], and whether the mat fitted inside the texture before clipping.
    """
    position = samples.position[board]
    design = np.column_stack([position, np.ones(len(position))])
    uv = samples.uv[board]
    coefficients, *_ = np.linalg.lstsq(design, uv, rcond=None)
    # Undo texture wrapping relative to the first fit, then fit again.
    predicted = design @ coefficients
    uv = predicted + ((uv - predicted + 0.5) % 1.0 - 0.5)
    coefficients, *_ = np.linalg.lstsq(design, uv, rcond=None)
    # Move the mapping so the board's centre lands in [0, 1), the copy of the
    # texture that holds the board.
    centre = np.array([np.mean(MAT_X), np.mean(MAT_Z), 1.0]) @ coefficients
    coefficients[2] -= np.floor(centre)

    corners = np.array([[x, z, 1.0] for x in MAT_X for z in MAT_Z]) @ coefficients
    inside = bool(
        np.all(corners >= -MAT_MARGIN) and np.all(corners <= 1.0 + MAT_MARGIN)
    )
    u = np.clip(corners[:, 0], 0.0, 1.0)
    image_y = np.clip(1.0 - corners[:, 1], 0.0, 1.0)
    edges = (
        float(u.min()),
        float(image_y.min()),
        float(u.max()),
        float(image_y.max()),
    )
    return edges, inside


def analyse_surfaces(
    surfaces: Iterable[Surface], texture_size: Tuple[int, int] = (0, 0)
) -> Optional[FieldLayout]:
    """Work out the board layout from meshes drawn with the field texture.

    Returns:
        The detected layout, or None when no part of the board uses the texture.
    """
    samples = sample_board(surfaces)
    hits = len(samples.uv)
    if not hits:
        return None

    counts = {
        name: int((samples.orientation == name).sum())
        for name in (ROTATION_0, ROTATION_180, UNSUPPORTED)
    }
    if not counts[ROTATION_0] and not counts[ROTATION_180]:
        return None
    rotation = ROTATION_180 if counts[ROTATION_180] > counts[ROTATION_0] else ROTATION_0

    # The duel mat is one continuous image: its samples share a single texel
    # density and a single world-to-texture offset. Trim, frames and pieces
    # packed elsewhere in the texture atlas do not, which keeps them out of the
    # position vote and the board rectangle.
    board = _continuous_board(samples, samples.orientation == rotation)

    in_bottom_half = samples.uv[board, 1] < 0.5  # Unity V = 0 is the bottom row
    bottom_share = float(in_bottom_half.mean())
    (left, top, right, bottom), mat_in_texture = _mat_rectangle(samples, board)

    return FieldLayout(
        bottom=bottom_share > 0.5,
        flipped=rotation == ROTATION_180,
        coverage=round(hits / samples.total, 4),
        board_coverage=round(int(board.sum()) / samples.total, 4),
        mat_in_texture=mat_in_texture,
        orientation_agreement=round(
            counts[rotation] / (counts[ROTATION_0] + counts[ROTATION_180]), 4
        ),
        position_agreement=round(max(bottom_share, 1 - bottom_share), 4),
        board_left=round(left, 4),
        board_top=round(top, 4),
        board_right=round(right, 4),
        board_bottom=round(bottom, 4),
        texture_width=int(texture_size[0]),
        texture_height=int(texture_size[1]),
    )


# --- Unity scene reading -------------------------------------------------


def _quaternion_matrix(rotation: Any) -> np.ndarray:
    x, y, z, w = rotation.x, rotation.y, rotation.z, rotation.w
    return np.array(
        [
            [1 - 2 * (y * y + z * z), 2 * (x * y - z * w), 2 * (x * z + y * w)],
            [2 * (x * y + z * w), 1 - 2 * (x * x + z * z), 2 * (y * z - x * w)],
            [2 * (x * z - y * w), 2 * (y * z + x * w), 1 - 2 * (x * x + y * y)],
        ]
    )


def world_matrix(transform: Any, max_depth: int = 256) -> np.ndarray:
    """Compose a Unity Transform with its parents into a 4x4 world matrix."""
    matrix = np.eye(4)
    depth = 0
    while transform is not None and depth < max_depth:
        local = np.eye(4)
        scale = transform.m_LocalScale
        position = transform.m_LocalPosition
        local[:3, :3] = _quaternion_matrix(transform.m_LocalRotation) @ np.diag(
            [scale.x, scale.y, scale.z]
        )
        local[:3, 3] = [position.x, position.y, position.z]
        matrix = local @ matrix
        father = transform.m_Father
        transform = father.read() if father and father.path_id else None
        depth += 1
    return matrix


def _object_name(obj: Any) -> str:
    """Read an object's name, cheaply when UnityPy can peek at it."""
    try:
        name = obj.peek_name()
    except Exception:  # pylint: disable=broad-exception-caught
        name = None
    if not isinstance(name, str):
        name = getattr(obj.read(), "m_Name", "")
    return name if isinstance(name, str) else ""


def find_field_texture(env: Any) -> Optional[Any]:
    """Return the ``Mat_XXX_01_BaseColor_near`` texture object of a bundle."""
    for obj in env.objects:
        if obj.type.name != "Texture2D":
            continue
        if FIELD_TEXTURE_PATTERN.search(_object_name(obj).lower()):
            return obj
    return None


def _component_pointers(game_object: Any) -> Sequence[Any]:
    pointers = []
    for component in getattr(game_object, "m_Components", []):
        pointers.append(getattr(component, "component", component))
    return pointers


def _mesh_arrays(mesh: Any) -> Optional[Tuple[np.ndarray, np.ndarray, np.ndarray]]:
    # Imported lazily so the analysis above stays usable without UnityPy.
    from UnityPy.helpers.MeshHelper import (  # pylint: disable=import-outside-toplevel
        MeshHandler,
    )

    handler = MeshHandler(mesh)
    handler.process()
    vertices = np.asarray(handler.m_Vertices, dtype=float)
    uvs = np.asarray(handler.m_UV0, dtype=float)
    if vertices.ndim != 2 or uvs.ndim != 2 or len(vertices) != len(uvs):
        return None
    triangles = [
        triangle for submesh in handler.get_triangles() for triangle in submesh
    ]
    if not triangles:
        return None
    return vertices[:, :3], uvs[:, :2], np.asarray(triangles, dtype=int)


def extract_surfaces(  # pylint: disable=too-many-locals,too-many-branches
    env: Any, texture_path_id: int
) -> List[Surface]:
    """Collect the static meshes in a bundle whose material uses a texture."""
    materials = set()
    for obj in env.objects:
        if obj.type.name != "Material":
            continue
        material = obj.read()
        for _, texture_env in material.m_SavedProperties.m_TexEnvs:
            if texture_env.m_Texture.path_id == texture_path_id:
                materials.add(obj.path_id)
                break

    surfaces = []
    for obj in env.objects:
        if obj.type.name != "MeshRenderer":
            continue
        try:
            renderer = obj.read()
            if not any(ptr.path_id in materials for ptr in renderer.m_Materials):
                continue
            game_object = renderer.m_GameObject.read()
            transform = mesh_filter = None
            for pointer in _component_pointers(game_object):
                if pointer.type.name == "Transform":
                    transform = pointer.read()
                elif pointer.type.name == "MeshFilter":
                    mesh_filter = pointer.read()
            if transform is None or mesh_filter is None:
                continue
            if not mesh_filter.m_Mesh.path_id:
                continue
            arrays = _mesh_arrays(mesh_filter.m_Mesh.read())
            if arrays is None:
                continue
            vertices, uvs, triangles = arrays
            homogeneous = np.c_[vertices, np.ones(len(vertices))]
            world = (world_matrix(transform) @ homogeneous.T).T[:, :3]
            surfaces.append(Surface(world, uvs, triangles))
        except Exception as error:  # pylint: disable=broad-exception-caught
            # One unreadable decoration must not hide the rest of the board.
            logger.debug("Skipping unreadable renderer %s: %s", obj.path_id, error)
    return surfaces


def detect_field_layout(env: Any, texture: Any = None) -> Optional[FieldLayout]:
    """Detect the board layout of a loaded field bundle.

    Args:
        env: Loaded UnityPy environment of the field bundle.
        texture: The bundle's near base-colour texture object, if already found.

    Returns:
        The layout, or None when the bundle has no field texture or no board
        surface drawn with it.
    """
    texture = texture if texture is not None else find_field_texture(env)
    if texture is None:
        return None
    texture_data = texture.read()
    size = (
        int(getattr(texture_data, "m_Width", 0)),
        int(getattr(texture_data, "m_Height", 0)),
    )
    return analyse_surfaces(extract_surfaces(env, texture.path_id), size)
