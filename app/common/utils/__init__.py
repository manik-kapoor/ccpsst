def enum(**enums):
    """
    Helper method to easily create a `Enum`.
    Makes use of Python's `type` function acting as a metaclass,
    i.e. a factory of classes
    http://www.dabeaz.com/py3meta/
    """
    return type('Enum', (), enums)