import imod_hpc

project = "imod-hpc"
copyright = "2026, Deltares"
author = "Deltares"
version = imod_hpc.__version__
release = imod_hpc.__version__

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.autosummary",
    "sphinx.ext.intersphinx",
    "sphinx.ext.viewcode",
    "numpydoc",
]
autosummary_generate = True
autodoc_typehints = "none"
numpydoc_show_class_members = False
numpydoc_validation_checks: set[str] = set()

intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "imod": ("https://deltares.github.io/imod-python/", None),
}

templates_path = ["_templates"]
exclude_patterns = ["_build"]

html_theme = "pydata_sphinx_theme"
html_title = f"imod-hpc {version}"
html_logo = "../imod_hpc/icons/imod-hpc.svg"
html_favicon = "../imod_hpc/icons/imod-hpc.ico"
html_theme_options = {
    "github_url": "https://github.com/Deltares-research/imod-hpc",
    "navigation_depth": 2,
    "show_toc_level": 2,
    "logo": {"text": "imod-hpc"},
}
