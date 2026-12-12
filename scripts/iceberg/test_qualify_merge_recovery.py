"""Check lost-ack reconciliation using a disposable local native table."""

import qualify_merge_recovery as drill
from pytest import MonkeyPatch


def test_lost_merge_ack_reconciles_original_receipt(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr(drill, "_ROWS", 257)
    result = drill.run_case("ack")
    assert result.head_advanced and result.receipt_recovered and not result.original_fenced
    assert result.final_rows == 257 and result.replay_verified and result.scratch_empty
