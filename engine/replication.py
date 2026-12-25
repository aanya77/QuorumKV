from dataclasses import dataclass

@dataclass(frozen=True)
class LogEntry:
    term: int
    index: int
    command: str

@dataclass(frozen=True)
class AppendEntriesResult:
    term: int
    success: bool
    match_index: int
    commit_index: int
    stepped_down: bool

def handle_append_entries(
    *,
    current_term: int,
    commit_index: int,
    log: list[LogEntry],
    leader_term: int,
    prev_log_index: int,
    prev_log_term: int,
    entries: list[LogEntry],
    leader_commit: int,
) -> AppendEntriesResult:
    if leader_term < current_term:
        return AppendEntriesResult(current_term, False, len(log), commit_index, False)

    new_term = max(current_term, leader_term)

    if prev_log_index > 0:
        if len(log) < prev_log_index:
            return AppendEntriesResult(new_term, False, len(log), commit_index, True)
        prev_entry = log[prev_log_index - 1]
        if prev_entry.term != prev_log_term:
            del log[prev_log_index - 1 :]
            return AppendEntriesResult(new_term, False, len(log), commit_index, True)

    for entry in entries:
        if entry.index <= len(log):
            if log[entry.index - 1].term != entry.term:
                del log[entry.index - 1 :]
                log.append(entry)
        else:
            log.append(entry)

    match_index = len(log)
    new_commit = commit_index
    if leader_commit > commit_index:
        new_commit = min(leader_commit, match_index)

    return AppendEntriesResult(new_term, True, match_index, new_commit, True)

def compute_quorum_commit_index(
    *,
    current_term: int,
    current_commit_index: int,
    log: list[LogEntry],
    match_indices_including_self: list[int],
    quorum: int,
) -> int:
    sorted_matches = sorted(match_indices_including_self, reverse=True)
    if len(sorted_matches) < quorum:
        return current_commit_index

    candidate_index = sorted_matches[quorum - 1]
    if candidate_index <= current_commit_index or candidate_index == 0:
        return current_commit_index

    entry = log[candidate_index - 1]
    if entry.term == current_term:
        return candidate_index
    return current_commit_index
