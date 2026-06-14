from collections.abc import Iterable


def average(values: Iterable[float]) -> float:
    prepared = list(values)
    if not prepared:
        raise ValueError("average requires at least one value")
    return round(sum(prepared) / len(prepared), 2)


def median(values: Iterable[float]) -> float:
    prepared = sorted(values)
    if not prepared:
        raise ValueError("median requires at least one value")

    middle = len(prepared) // 2
    if len(prepared) % 2 == 1:
        return round(prepared[middle], 2)
    return round((prepared[middle - 1] + prepared[middle]) / 2, 2)


def minute_metrics(temperatures: Iterable[float], humidities: Iterable[float]) -> tuple[float, float]:
    temperatures = list(temperatures)
    humidities = list(humidities)
    if len(temperatures) != len(humidities):
        raise ValueError("temperature and humidity arrays must describe the same events")
    return average(temperatures), median(humidities)

