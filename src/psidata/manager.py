import logging
log = logging.getLogger(__name__)

import fnmatch
import json
import os
from pathlib import Path, PurePath

from joblib import Parallel, delayed
from tqdm.auto import tqdm

from matplotlib.backends.backend_pdf import PdfPages
import matplotlib.pyplot as plt
import numpy as np

from psiaudio.util import get_cb


class ProgressParallel(Parallel):
    '''
    Provide a progressbar to track status of parallel jobs
    '''
    def __init__(self, use_tqdm=True, total=None, *args, **kwargs):
        self._use_tqdm = use_tqdm
        self._total = total
        super().__init__(*args, **kwargs)

    def __call__(self, *args, **kwargs):
        with tqdm(disable=not self._use_tqdm, total=self._total) as self._pbar:
            return Parallel.__call__(self, *args, **kwargs)

    def print_progress(self):
        if self._total is None:
            self._pbar.total = self.n_dispatched_tasks
        self._pbar.n = self.n_completed_tasks
        self._pbar.refresh()


class CallbackManager:

    def __init__(self, cb, autoclose_figures=True):
        self._cb = cb
        self._autoclose_figures = autoclose_figures

    def __enter__(self):
        self._cb(0)
        return self

    def __call__(self, value):
        return self._cb(value)

    def __exit__(self, exc_type, exc_value, exc_tb):
        self._cb(1)
        if self._autoclose_figures:
            plt.close('all')


def add_default_options(parser):
    parser.add_argument('folder', type=str, help='Folder containing data')
    parser.add_argument('-m', '--mode', choices=['process', 'reprocess', 'clear'], default='process')
    parser.add_argument('--halt-on-error', action='store_true', help='Stop on error?')
    parser.add_argument('--logging-level', type=str, help='Logging level')
    parser.add_argument('--n-jobs', type=int, default=1)
    parser.add_argument('--dataset-manager', type=str, default='combined-zip',
                        choices=DATASET_MANAGERS.keys(),
                        help='Dataset manager to use')
    parser.add_argument('--include', type=str, action='append', metavar='PATTERN',
                        help='Only process recordings whose name matches this '
                        'pattern (e.g., "*freefield*" or "*G020-1*"; quote it '
                        'so the shell does not expand it). Case-sensitive. '
                        'Repeat to include recordings matching any of them.')


def is_recording(path):
    '''
    True if path is a psiexperiment recording: a zip, or an unzipped folder
    containing io.json. A folder named after the zip it holds (the layout
    `CombinedZipDatasetManager` saves results into) is not a recording.
    '''
    path = Path(path)
    if path.is_dir():
        return (path / 'io.json').exists()
    return path.suffix == '.zip'


def default_find_paths(folder, glob_pattern):
    '''
    Yield the recordings in folder that match glob_pattern. If folder is
    itself a recording, yield it if its name matches the last part of
    glob_pattern (e.g., `*trf*` of `**/*trf*`).
    '''
    folder = Path(folder).resolve()
    if is_recording(folder):
        if fnmatch.fnmatch(folder.name, PurePath(glob_pattern).name):
            yield folder
        else:
            log.warning('%s does not match %s; skipping', folder,
                        glob_pattern)
        return

    for filename in folder.glob(glob_pattern):
        if is_recording(filename):
            yield filename


def matches_include(path, include):
    '''
    True if the name of the recording at path matches any of the glob patterns
    in include (case-sensitive), or if include is empty or None.
    '''
    if not include:
        return True
    name = PurePath(path).name
    return any(fnmatch.fnmatchcase(name, pattern) for pattern in include)


def process_files(glob_pattern, fn, folder, cb='tqdm', mode='process',
                  halt_on_error=False, logging_level=None,
                  expected_suffixes=None, n_jobs=1, dataset_manager='split',
                  pathfinder=default_find_paths, manager_kw=None,
                  include=None):
    '''
    Parameters
    ----------
    ...
    manager_kw : {None, dict}
        If provided, will be passed to the dataset manager class at
        initialization. Useful for modifying the default file template
        generated.
    include : {None, str, list of str}
        If provided, only recordings whose name matches one of these glob
        patterns (e.g., `*freefield*` or `*G020-1*`) are processed, on top
        of `glob_pattern`. Matching is case-sensitive.
    '''
    if isinstance(include, str):
        include = [include]

    if manager_kw is None:
        manager_kw = {}
    manager_class = DATASET_MANAGERS[dataset_manager]

    # Override callback if we are running in parallel otherwise it's messy
    if n_jobs > 1:
        cb = None

    def _process_file(filename):
        nonlocal cb
        nonlocal mode
        nonlocal expected_suffixes
        log.info('Processing %s', filename)

        manager = manager_class(filename, cb=cb, **manager_kw)
        if mode == 'process' and manager.is_processed(expected_suffixes):
            pass
        elif mode == 'process' and not manager.is_processed(expected_suffixes):
            fn(filename, manager=manager)
            return True
        elif mode == 'reprocess':
            fn(filename, manager=manager)
            return True
        elif mode == 'clear':
            manager.clear(expected_suffixes)
            return True
        return False

    if logging_level is not None:
        logging.basicConfig(level=logging_level.upper())

    processed = []
    skipped = []
    errors = []

    jobs = []
    for filename in pathfinder(folder, glob_pattern):
        if not matches_include(filename, include):
            continue
        if n_jobs == 1:
            try:
                if _process_file(filename):
                    processed.append(filename)
                else:
                    skipped.append(filename)
            except KeyboardInterrupt:
                # Don't capture this otherwise it just keeps continuing with the
                # next file.
                raise
            except Exception as e:
                if halt_on_error:
                    raise
                errors.append((filename, e))
                # Include the error itself; the filename alone gives no clue
                # what went wrong.
                print(f'Error processing {filename}\n    {type(e).__name__}: {e}')
            finally:
                plt.close('all')
        else:
            job = delayed(_process_file)(filename)
            jobs.append(job)

    if n_jobs == 1:
        print(f'Processed {len(processed)} files with {len(errors)} errors. {len(skipped)} files were skipped.')
    else:
        result = ProgressParallel(n_jobs=n_jobs)(jobs)
        n_processed = sum(result)
        n_skipped = len(result) - n_processed
        print(f'Processed {n_processed} files. {n_skipped} files were skipped.')


class PsiDataJsonEncoder(json.JSONEncoder):

    def default(self, obj):
        if isinstance(obj, np.bool_):
            return bool(obj)
        elif isinstance(obj, np.integer):
            return int(obj)
        elif isinstance(obj, np.floating):
            return float(obj)
        elif isinstance(obj, np.ndarray):
            return obj.tolist()
        elif isinstance(obj, Path):
            return str(obj)
        elif callable(obj):
            return f'{obj.__module__}.{obj.__name__}'
        else:
            return super().default(obj)


class BaseDatasetManager:

    def __init__(self, path, cb='tqdm', file_template=None):
        '''
        Manages paths of processed files given the relative path between the
        raw and processed directory structure.

        Parameters
        ----------
        path : {str, Path}
            Base path containing raw data
        cb : str
            Callback to use for showing processing status. See `get_cb` for
            options.
        file_template : {None, str, callable}
            If None, defaults to the filename stem. If callable, must be a
            function that takes the full path and returns a string.
        '''
        self.path = Path(path)
        self.cb = cb
        if file_template is None:
            self.file_template = f'{self.path.stem}'
        elif callable(file_template):
            self.file_template = file_template(path=self.path)
        else:
            self.file_template = file_template
        log.info('Manager file template is %s', self.file_template)

    def create_cb(self, cb=None):
        if cb is None:
            cb = self.cb
        return CallbackManager(get_cb(cb, self.path.stem))

    def get_proc_path(self):
        raise NotImplementedError

    def get_proc_filename(self, suffix, mkdir=True):
        proc_path = self.get_proc_path()
        proc_path.mkdir(exist_ok=True, parents=True)
        return proc_path / f'{self.file_template} {suffix}'

    def is_processed(self, suffixes):
        if isinstance(suffixes, str):
            suffixes = [suffixes]
        for suffix in suffixes:
            if not (file := self.get_proc_filename(suffix)).exists():
                log.info('Is not processed because %s file is missing', file)
                return False
        return True

    def save_dict(self, d, suffix):
        filename = self.get_proc_filename(suffix)
        filename.write_text(json.dumps(d, indent=4, cls=PsiDataJsonEncoder))

    def save_fig(self, figure, suffix, add_filename=True):
        filename = self.get_proc_filename(suffix)
        if add_filename:
            figure.suptitle(filename.stem)
        figure.savefig(filename, bbox_inches='tight')

    def save_figs(self, figures, suffix):
        filename = self.get_proc_filename(suffix).with_suffix('.pdf')
        with PdfPages(filename) as pdf:
            for figure in figures:
                pdf.savefig(figure, bbox_inches='tight')

    def save_dataframe(self, df, suffix, **kw):
        filename = self.get_proc_filename(suffix)
        df.to_csv(filename, **kw)

    save_df = save_dataframe

    def clear(self, suffixes):
        for suffix in suffixes:
            filename = self.get_proc_filename(suffix)
            if filename.exists():
                filename.unlink()


class ClassicDatasetManager(BaseDatasetManager):
    '''
    This saves the processed data to the same folder as the experiment. No
    infomrmation is added to the requested file suffix.

    This is the classic approach that was previously implemented.
    '''
    def get_proc_path(self):
        return self.path

    def get_proc_filename(self, suffix, mkdir=True):
        proc_path = self.get_proc_path()
        proc_path.mkdir(exist_ok=True, parents=True)
        return proc_path / f'{suffix}'


class CombinedZipDatasetManager(BaseDatasetManager):
    '''
    This saves the processed data to the parent folder of the experiment

    This is a special-case for experiments that have been converted to a zip
    file and then stored in a folder with the same name as the zip file.
    '''

    def get_proc_path(self):
        return self.path.parent


class SplitDatasetManager(BaseDatasetManager):
    '''
    This saves the processed data to a different directory than that of the
    experiment.
    '''

    def __init__(self, path, raw_dir=None, proc_dir=None, cb='tqdm', file_template=None):
        '''
        Manages paths of processed files given the relative path between the
        raw and processed directory structure.

        Parameters
        ----------
        raw_dir : {None, str, Path}
            Base path containing raw data
        proc_dir : {None, str, Path}
            Base path containing processed data
        file_template : {None, str}
            If None, defaults to the filename stem
        '''
        super().__init__(path, cb=cb, file_template=file_template)
        if raw_dir is None:
            raw_dir = os.environ.get('PSIDATA_RAW_DIR', None)
        if proc_dir is None:
            proc_dir = os.environ.get('PSIDATA_PROC_DIR', None)
        self.raw_dir = Path(raw_dir)
        self.proc_dir = Path(proc_dir)

    def get_proc_path(self):
        return self.proc_dir / self.path.parent.relative_to(self.raw_dir) / self.path.stem


DATASET_MANAGERS = {
    'classic': ClassicDatasetManager,
    'combined-zip': CombinedZipDatasetManager,
    'split': SplitDatasetManager,
}
