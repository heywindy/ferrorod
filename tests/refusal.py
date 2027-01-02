"""What ferrorod says when it does not answer. A test that holds one answer of ours against another has to send both through `answered`: two
refusals are equal too, and say nothing."""


def is_refusal(said): return isinstance(said, (str, BaseException)) and any(mark in str(said) for mark in ("UNSUPPORTED_FEATURE", "cannot do this yet"))


def answered(said):
    if is_refusal(said): raise AssertionError("refused, where an answer was asked for: " + str(said)[:400])
    return said
