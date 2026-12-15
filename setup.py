# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

from Cython.Build import cythonize  # pyright: ignore[reportUnknownVariableType]
from setuptools import Extension, setup

extensions = [
    Extension(
        name="aiosse.machine",
        sources=["src/aiosse/machine.pyx"],
    )
]

setup(
    ext_modules=cythonize(  # pyright: ignore[reportUnknownArgumentType]
        extensions,
        compiler_directives={
            "language_level": "3",
            "boundscheck": False,
            "wraparound": False,
        },
    )
)
