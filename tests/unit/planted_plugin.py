"""
A plugin module that fails the moment it is imported.

``test_registry.py`` registers it under a name nobody asks for: importing it
stands for a hostile or broken package running code at load time.
"""

raise RuntimeError("the planted plugin was imported")
