# Cloud Migration Demo

An agent migrates a simulated service deployment between cloud regions and revises its plan when the live state changes.

## Language

**Selective rollback**:
Reversal of completed migration work invalidated by changed conditions, including dependent work that can no longer be used. Completed work that remains valid is preserved.

**Revised plan**:
A migration plan formed from the current environment and the completed work that can still be reused after the original plan becomes infeasible.
