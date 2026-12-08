import pandas as pd
import pytest

from psidata.recording import Recording


class FakeRecording:
    '''
    Just enough of a recording for `Recording.get_setting`
    '''
    _setting_table = 'settings'

    def __init__(self, **columns):
        self.settings = pd.DataFrame(columns)

    get_setting = Recording.get_setting


@pytest.fixture
def recording():
    # Not sorted, and the most common value is neither the smallest, the
    # largest, the first nor the last.
    return FakeRecording(reject_threshold=[3.0, 1.0, 2.0, 2.0, 2.0, 0.5])


def test_unique():
    assert FakeRecording(x=[1.5, 1.5, 1.5]).get_setting('x') == 1.5


def test_not_unique_raises(recording):
    with pytest.raises(ValueError, match='not unique'):
        recording.get_setting('reject_threshold')


def test_first(recording):
    assert recording.get_setting('reject_threshold', reconcile='first') == 3.0


def test_last(recording):
    assert recording.get_setting('reject_threshold', reconcile='last') == 0.5


def test_frequency(recording):
    assert recording.get_setting('reject_threshold', reconcile='frequency') == 2.0


def test_unsupported_reconcile(recording):
    with pytest.raises(ValueError, match='Unsupported reconcile'):
        recording.get_setting('reject_threshold', reconcile='middle')


def test_missing_default(recording):
    assert recording.get_setting('missing', default=None) is None
    with pytest.raises(KeyError):
        recording.get_setting('missing')
