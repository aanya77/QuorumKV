from dataclasses import dataclass

@dataclass(frozen=True)
class VoteDecision:
    term: int
    vote_granted: bool
    voted_for: str | None
    stepped_down: bool

def is_candidate_log_up_to_date(
    cand_last_term: int,
    cand_last_index: int,
    my_last_term: int,
    my_last_index: int,
) -> bool:
    if cand_last_term != my_last_term:
        return cand_last_term > my_last_term
    return cand_last_index >= my_last_index

def evaluate_vote_request(
    *,
    current_term: int,
    voted_for: str | None,
    my_last_term: int,
    my_last_index: int,
    candidate_id: str,
    candidate_term: int,
    candidate_last_term: int,
    candidate_last_index: int,
) -> VoteDecision:
    stepped_down = False

    if candidate_term < current_term:
        return VoteDecision(current_term, False, voted_for, stepped_down)

    if candidate_term > current_term:
        current_term = candidate_term
        voted_for = None
        stepped_down = True

    can_vote = voted_for in (None, candidate_id)
    log_ok = is_candidate_log_up_to_date(
        candidate_last_term,
        candidate_last_index,
        my_last_term,
        my_last_index,
    )

    if can_vote and log_ok:
        return VoteDecision(current_term, True, candidate_id, stepped_down)

    return VoteDecision(current_term, False, voted_for, stepped_down)
