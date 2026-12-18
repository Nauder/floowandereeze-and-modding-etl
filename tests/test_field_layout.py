"""Field board layout detection from synthetic scenes (no game files needed)."""

# pylint: disable=missing-function-docstring

from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pytest

from services.field_layout import (
    MAT_X,
    MAT_Z,
    Surface,
    analyse_surfaces,
    detect_field_layout,
    find_field_texture,
    world_matrix,
)

WIDTH = MAT_X[1] - MAT_X[0]  # the mat spans the texture's full width
DEPTH = MAT_Z[1] - MAT_Z[0]


def quad(x_range, z_range, uv_of, height=0.0):
    """A flat rectangle at ``height``, textured by ``uv_of(x, z)``."""
    vertices = np.array([[x, height, z] for x in x_range for z in z_range], dtype=float)
    uvs = np.array([uv_of(x, z) for x, _, z in vertices], dtype=float)
    return Surface(vertices, uvs, np.array([[0, 1, 3], [0, 3, 2]]))


def board(uv_of, **kwargs):
    return quad(MAT_X, MAT_Z, uv_of, **kwargs)


def upright(far_v):
    """Opponent's side (z = 0) towards the texture's top, centre line at far_v."""
    return lambda x, z: ((x - MAT_X[0]) / WIDTH, far_v + z / WIDTH)


def rotated(far_v):
    """The same board stored rotated by 180 degrees."""
    return lambda x, z: (1 - (x - MAT_X[0]) / WIDTH, far_v - z / WIDTH)


def assert_rectangle(layout, top, bottom):
    assert layout.board_left == pytest.approx(0, abs=0.01)
    assert layout.board_right == pytest.approx(1, abs=0.01)
    assert layout.board_top == pytest.approx(top, abs=0.01)
    assert layout.board_bottom == pytest.approx(bottom, abs=0.01)


def test_upright_board_in_top_half():
    layout = analyse_surfaces([board(upright(0.88))], (2048, 2048))
    assert (layout.bottom, layout.flipped, layout.reliable) == (False, False, True)
    assert_rectangle(layout, top=0.12, bottom=0.12 + DEPTH / WIDTH)
    assert (layout.texture_width, layout.texture_height) == (2048, 2048)


def test_rotated_board_in_top_half_matches_flipped_preset():
    layout = analyse_surfaces([board(rotated(0.5))])
    assert (layout.bottom, layout.flipped, layout.reliable) == (False, True, True)
    # The Floowandereeze FLIPPED preset is (0, 311, 2048, 1023) of 2048 pixels.
    assert_rectangle(layout, top=311 / 2048, bottom=1023 / 2048)


def test_upright_board_in_bottom_half():
    layout = analyse_surfaces([board(upright(0.5))])
    assert (layout.bottom, layout.flipped, layout.reliable) == (True, False, True)
    assert_rectangle(layout, top=0.5, bottom=0.5 + DEPTH / WIDTH)


def test_repeated_texture_coordinates_are_wrapped():
    shifted = upright(0.88)
    layout = analyse_surfaces([board(lambda x, z: np.add(shifted(x, z), (3, -2)))])
    assert (layout.bottom, layout.flipped, layout.reliable) == (False, False, True)
    assert_rectangle(layout, top=0.12, bottom=0.12 + DEPTH / WIDTH)


def test_board_split_into_tiles():
    mapping = rotated(0.5)
    tiles = [
        quad((x, x + 8), (z, z + 5), mapping)
        for x in np.arange(-32, 32, 8)
        for z in np.arange(-22, 0, 5)
    ]
    layout = analyse_surfaces(tiles)
    assert (layout.bottom, layout.flipped, layout.reliable) == (False, True, True)


def test_prop_above_board_is_ignored():
    """Props drawn from elsewhere in the texture hide, but do not move, the mat."""
    prop = quad((-12, 12), (-15, -5), lambda x, z: (0.1 + x / 300, 0.1 + z / 300), 1.0)
    layout = analyse_surfaces([board(upright(0.88)), prop])
    assert (layout.bottom, layout.flipped, layout.reliable) == (False, False, True)
    assert_rectangle(layout, top=0.12, bottom=0.12 + DEPTH / WIDTH)
    assert layout.board_coverage < layout.coverage


def test_relocated_pieces_do_not_stretch_rectangle():
    """Pieces at the board's scale but packed elsewhere in the atlas."""
    mapping = upright(0.88)
    piece = quad(
        (-8, 0), (-10, -2), lambda x, z: np.add(mapping(x, z), (0, -0.45)), 0.5
    )
    layout = analyse_surfaces([board(mapping), piece])
    assert_rectangle(layout, top=0.12, bottom=0.12 + DEPTH / WIDTH)


def test_walls_and_distant_geometry_are_ignored():
    wall = Surface(
        np.array([[-30, 0, -10], [30, 0, -10], [-30, 5, -10], [30, 5, -10]], float),
        np.array([[0, 0], [1, 0], [0, 1], [1, 1]], float),
        np.array([[0, 1, 3], [0, 3, 2]]),
    )
    far_away = quad((40, 60), (-22, 0), upright(0.88))
    assert analyse_surfaces([wall, far_away]) is None


def test_no_surfaces():
    assert analyse_surfaces([]) is None


def test_mirrored_board_is_not_supported():
    def mirrored(x, z):
        return ((x - MAT_X[0]) / WIDTH, 0.5 - z / WIDTH)

    assert analyse_surfaces([board(mirrored)]) is None


def test_small_patch_is_unreliable():
    patch = quad((-3, 3), (-12, -8), upright(0.88))
    layout = analyse_surfaces([patch])
    assert layout is not None and not layout.reliable
    assert layout.to_dict()["reliable"] is False


def test_mat_outside_texture_is_unreliable():
    # Same density as a real board, but projecting past the texture's bottom.
    layout = analyse_surfaces([board(upright(0.3))])
    assert not layout.mat_in_texture
    assert not layout.reliable


def _transform(position=(0, 0, 0), rotation=(0, 0, 0, 1), scale=(1, 1, 1), father=None):
    def vector(values):
        return SimpleNamespace(**dict(zip("xyz", values)))

    return SimpleNamespace(
        m_LocalPosition=vector(position),
        m_LocalRotation=SimpleNamespace(**dict(zip("xyzw", rotation))),
        m_LocalScale=vector(scale),
        m_Father=SimpleNamespace(path_id=1 if father else 0, read=lambda: father),
    )


def test_world_matrix_composes_parents():
    parent = _transform(position=(10, 0, 0), rotation=(0, 1, 0, 0))  # 180 about Y
    child = _transform(position=(1, 2, 3), scale=(2, 2, 2), father=parent)
    point = world_matrix(child) @ np.array([1, 0, 0, 1])
    # Child: scale then move to (3, 2, 3); parent: turn to (-3, 2, -3), move.
    assert point[:3] == pytest.approx([7, 2, -3])


def test_find_field_texture_uses_names():
    other = MagicMock()
    other.type.name = "Texture2D"
    other.peek_name.return_value = "fxt_sand_001"
    field = MagicMock()
    field.type.name = "Texture2D"
    field.peek_name.return_value = "Mat_053_01_BaseColor_near"
    env = SimpleNamespace(objects=[other, field])
    assert find_field_texture(env) is field


def test_bundle_without_field_texture():
    assert detect_field_layout(SimpleNamespace(objects=[])) is None
