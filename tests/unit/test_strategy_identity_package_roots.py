import json
from pathlib import Path

import pytest

from kehrnel.contracts.package_digest import PackageLayoutError, compute_package_digest
from kehrnel.engine.core.manifest import StrategyManifest
from kehrnel.engine.core.strategy_identity import registration_identity


def make_pack(root, *, specification=False):
    base = root / 'specification' if specification else root
    base.mkdir(parents=True)
    data = dict(id='synthetic.identity', name='Synthetic identity', domain='synthetic', version='1')
    (base / 'manifest.json').write_text(json.dumps(data))
    (root / 'strategy.py').write_text('VALUE = 1\n')
    manifest = StrategyManifest(**data)
    manifest.pack_root = str(base)
    return manifest


@pytest.mark.parametrize('specification', [False, True])
def test_root_symlink_is_rejected_before_any_package_read(tmp_path, monkeypatch, specification):
    actual = tmp_path / 'actual'
    manifest = make_pack(actual, specification=specification)
    link = tmp_path / 'alias'
    link.symlink_to(actual, target_is_directory=True)
    manifest.pack_root = str(link / 'specification' if specification else link)
    def no_read(*args, **kwargs):
        raise AssertionError('No package bytes may be read through a symlinked root')
    monkeypatch.setattr(Path, 'read_bytes', no_read)
    monkeypatch.setattr(Path, 'read_text', no_read)
    with pytest.raises(PackageLayoutError, match='symlink'):
        registration_identity(manifest)


def test_symlinked_specification_directory_is_rejected(tmp_path, monkeypatch):
    actual = tmp_path / 'actual'
    manifest = make_pack(actual)
    package = tmp_path / 'package'
    package.mkdir()
    (package / 'specification').symlink_to(actual, target_is_directory=True)
    manifest.pack_root = str(package / 'specification')
    monkeypatch.setattr(Path, 'read_bytes', lambda *args, **kwargs: pytest.fail('read before layout validation'))
    with pytest.raises(PackageLayoutError, match='symlink'):
        registration_identity(manifest)


def test_specification_identity_covers_sibling_code_and_assets(tmp_path):
    root = tmp_path / 'package'
    manifest = make_pack(root, specification=True)
    first = registration_identity(manifest)['packageDigest']
    assert first == compute_package_digest(root)
    assert first != compute_package_digest(root / 'specification')
    (root / 'strategy.py').write_text('VALUE = 2\n')
    second = registration_identity(manifest)['packageDigest']
    assert second != first
    (root / 'assets').mkdir()
    (root / 'assets' / 'rules.json').write_text('{"rule": 1}')
    assert registration_identity(manifest)['packageDigest'] != second


def test_package_root_and_manifest_directory_have_identical_reference(tmp_path):
    root = tmp_path / 'package'
    manifest = make_pack(root, specification=True)
    expected = registration_identity(manifest)
    manifest.pack_root = str(root)
    assert registration_identity(manifest) == expected


def test_symlink_outside_specification_is_not_omitted_from_validation(tmp_path):
    root = tmp_path / 'package'
    manifest = make_pack(root, specification=True)
    outside = tmp_path / 'outside.py'
    outside.write_text('VALUE = 2')
    (root / 'extension.py').symlink_to(outside)
    with pytest.raises(PackageLayoutError, match='symlink'):
        registration_identity(manifest)
