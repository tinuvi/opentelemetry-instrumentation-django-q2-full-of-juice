# The one distribution this library instruments. It ships the `django_q` import
# package under a name of its own: with `django-q2` installed instead, the check
# finds nothing and `instrument()` logs the conflict and does nothing.
_instruments = ("django-q2-full-of-juice >= 0.5.0",)
