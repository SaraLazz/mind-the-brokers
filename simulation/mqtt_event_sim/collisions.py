"""Shared design-time sizing; never consult the realized relay population."""
import math


def sharing_probability(publishers, topics):
    """Expected fraction of publishers sharing a topic with at least one other."""
    if publishers <= 1:
        return 0.0
    if topics == 1:
        return 1.0
    return -math.expm1((publishers - 1) * math.log1p(-1 / topics))


def minimum_topics(publishers, target=0.1):
    if isinstance(publishers, bool) or not isinstance(publishers, int) or publishers < 1:
        raise ValueError("publishers must be a positive integer")
    if isinstance(target, bool) or not isinstance(target, (int, float)) or not 0 < target < 1:
        raise ValueError("collision target must be strictly between zero and one")
    if publishers == 1:
        return 1
    count = max(2, math.ceil(-1 / math.expm1(math.log1p(-target) / (publishers - 1))))
    while sharing_probability(publishers, count) > target:
        count += 1
    while count > 1 and sharing_probability(publishers, count - 1) <= target:
        count -= 1
    return count
