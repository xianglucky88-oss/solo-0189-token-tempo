"""Rational time coordinates for exact cycle and replay comparisons."""
from fractions import Fraction


def time(value):
    if isinstance(value, bool) or not isinstance(value, (int, Fraction)):
        raise TypeError('expected exact integer or Fraction time')
    return Fraction(value)
