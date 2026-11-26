#!/usr/bin/env bash
#
# Vocabulary gate: fail when a synonym of the vocabulary in VOCABULARY.md
# reappears in the sources. Run from the repository root.
#
# Usage: ./deploy/check-vocabulary.sh

set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}" || exit 1

status=0

check() {
    local label="$1" pattern="$2" flags="${3:-}"
    local hits
    hits="$(grep -rnE ${flags} "${pattern}" src --include='*.rs' | grep -v 'NexusNet/src/sidecar_protocol.rs' || true)"
    if [ -n "${hits}" ]; then
        echo "FAIL ${label}" >&2
        echo "${hits}" | head -20 >&2
        status=1
    else
        echo "ok   ${label}"
    fi
}

check 'no Task* identifiers'      '\bTask[A-Z][A-Za-z]*'
check 'no action= log field'      'action=\{'
check 'no task_* identifiers'     '\b(task_queue|task_entry|task_dir|task_socket|task_client|task_ready|fail_task|discard_task|complete_task)\b'
check 'no bundle wording'         '\bbundle\b' -i
check 'no sidecar wording'        '\bsidecar\b' -i
check 'no import/download verbs'  '\b(import_unit|import_missing_units|import_local_deps|download_artifact|download_outputs)\b'
check 'no upload_* verbs'         '\b(upload_plan|upload_artifact|upload_unit_artifacts|upload_error)\b'
check 'no old wire variants'      '\b(FetchUnit|ArtifactGet|TaskStatus|TaskReady|ResultAck|UnitUpload)\b'
check 'no output_error code'      '"output_error"'
check 'no Chinese synonyms'       '结果缓存|编译包|清单|任务失败|本地任务|远端任务'
check 'no stale socket name'      'task\.sock|TASK_SOCKET'

exit "${status}"
