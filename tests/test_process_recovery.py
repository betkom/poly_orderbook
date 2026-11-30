import subprocess
import sys

from poly_orderbook import journal
from poly_orderbook.archive import seal_pending
from poly_orderbook.config import Config
from poly_orderbook.replay import replay_at


def test_hard_process_exit_preserves_journal_and_recovery_gap(tmp_path):
    script = """
import os, sys
from pathlib import Path
from poly_orderbook import journal
from poly_orderbook.domain import dumps
path = Path(sys.argv[1])
journal.initialize(path)
journal.start_recording(path, 'crash', 1, ({'asset_ids':['yes','no']},))
journal.append_frame(path, 'crash', 'before', 100, 100, dumps({
    'event_type':'book','asset_id':'yes','bids':[{'price':'0.4','size':'8'}],'asks':[]
}))
os._exit(23)
"""
    config = Config(data_dir=tmp_path)
    result = subprocess.run([sys.executable, "-c", script, str(config.journal)], check=False)
    assert result.returncode == 23
    assert len(journal.read_frames(config.journal, "crash")) == 1
    journal.recover_interrupted(config.journal, 200, 200)
    seal_pending(config, force=True, now_ns=200)
    assert not replay_at(config, "yes", 150, "crash").available
    assert len(journal.read_frames(config.journal, "crash")) == 2
