"""Сравнение текущего briefing и типизированной карты без нового прогона модели.

Полный ITT, McNemar и holdout здесь не считаются: для них нужен отдельный
прогон ``current-graph`` против ``typed-graph``. Память и adaptive strategy
не включаются, пока нет сигнала на end-to-end.
"""

from __future__ import annotations

from beartype import beartype


@beartype
def hits_at_k(ranked: list[str], gold: list[str], k: int) -> bool:
    """Все gold-файлы попали в первые ``k`` путей."""
    if len(gold) == 0:
        return False
    window = set(ranked[:k])
    return all(path in window for path in gold)


@beartype
def reciprocal_rank(ranked: list[str], gold: list[str]) -> float:
    """MRR по лучшему gold-файлу. Пустой список даёт 0."""
    gold_set = set(gold)
    for index, path in enumerate(ranked, start=1):
        if path in gold_set:
            return 1.0 / index
    return 0.0


@beartype
def extra_files(ranked: list[str], gold: list[str], k: int) -> int:
    """Сколько путей в окне не входят в gold."""
    gold_set = set(gold)
    return sum(1 for path in ranked[:k] if path not in gold_set)


@beartype
def arm_metrics(ranked: list[str], gold: list[str], k: int = 10) -> dict[str, float | int | bool]:
    """Метрики одной руки на одной задаче."""
    return {
        "all_gold_at_k": hits_at_k(ranked, gold, k),
        "mrr": reciprocal_rank(ranked, gold),
        "extra_files": extra_files(ranked, gold, k),
        "unit_recall": _unit_recall(ranked, gold),
    }


@beartype
def compare_arms(
    current: list[str], typed: list[str], gold: list[str], k: int = 10
) -> dict[str, object]:
    """Пара рук. Порог стоимости input сюда не входит: его меряет прогон."""
    return {
        "k": k,
        "gold_files": len(gold),
        "multi_file": len(gold) > 1,
        "current": arm_metrics(current, gold, k),
        "typed": arm_metrics(typed, gold, k),
    }


@beartype
def _unit_recall(ranked: list[str], gold: list[str]) -> float:
    if len(gold) == 0:
        return 0.0
    found = sum(1 for path in gold if path in set(ranked))
    return found / len(gold)
