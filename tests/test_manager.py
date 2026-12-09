import pytest

from psidata.manager import default_find_paths, is_recording, matches_include, process_files


PATTERN = '**/*trf*'
NAME = '20261201-094357 Brad G024-3 diotic trf_freefield'


def find(folder, pattern=PATTERN):
    return sorted(default_find_paths(folder, pattern))


@pytest.fixture
def combined_zip(tmp_path):
    '''
    The combined-zip layout: the zip in a folder of the same name, with the
    processed results beside it.
    '''
    outer = tmp_path / 'G024-3' / NAME
    outer.mkdir(parents=True)
    zip_path = outer / f'{NAME}.zip'
    zip_path.touch()
    (outer / f'{NAME}.zip.md5').touch()
    (outer / f'{NAME} trf envelope.csv').touch()
    (outer / f'{NAME} trf.pdf').touch()
    return zip_path


@pytest.fixture
def unzipped(tmp_path):
    path = tmp_path / NAME
    path.mkdir()
    (path / 'io.json').touch()
    return path


def test_is_recording(combined_zip, unzipped):
    assert is_recording(combined_zip)
    assert is_recording(unzipped)
    assert not is_recording(combined_zip.parent)
    assert not is_recording(combined_zip.with_suffix('.zip.md5'))
    assert not is_recording(combined_zip.parent / f'{NAME} trf envelope.csv')


def test_single_zip(combined_zip, monkeypatch, tmp_path):
    # Yields the full path, so it does not depend on the working directory.
    monkeypatch.chdir(tmp_path)
    assert find(combined_zip) == [combined_zip.resolve()]


def test_single_zip_no_match(combined_zip):
    assert find(combined_zip, '**/*abr_io*') == []


def test_single_unzipped(unzipped):
    assert find(unzipped) == [unzipped.resolve()]


def test_outer_folder(combined_zip):
    # The folder named after the zip is not a recording itself; only the zip
    # inside it is found.
    assert find(combined_zip.parent) == [combined_zip.resolve()]


def test_parent_folder(combined_zip, unzipped, tmp_path):
    assert find(tmp_path) == sorted([combined_zip.resolve(),
                                     unzipped.resolve()])


def test_parent_folder_no_match(combined_zip):
    assert find(combined_zip.parent.parent, '**/*abr_io*') == []


@pytest.mark.parametrize('include, expected', [
    (None, True),
    ([], True),
    (['*freefield*'], True),
    (['*G024-3*'], True),
    (['*G020-1*'], False),
    (['*G020-1*', '*trf*'], True),
    # Case-sensitive, and the pattern must match the whole name.
    (['*FREEFIELD*'], False),
    (['G024-3'], False),
])
def test_matches_include(combined_zip, include, expected):
    assert matches_include(combined_zip, include) == expected


def test_process_files_include(combined_zip, tmp_path):
    seen = []

    def fn(filename, manager):
        seen.append(filename)

    for include, expected in ((['*G020-1*'], []), ('*G024-3*', [combined_zip.resolve()])):
        seen.clear()
        process_files(PATTERN, fn, tmp_path, cb=None, mode='reprocess',
                      dataset_manager='combined-zip',
                      include=include, halt_on_error=True)
        assert seen == expected
