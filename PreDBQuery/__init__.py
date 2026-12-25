"""PreDBQuery — interactive/read half of PreDBSQL."""

import supybot
import supybot.world as world

__version__ = "1.0"
# XXX Replace this with an appropriate author or supybot.Author instance.
__author__ = supybot.Author("klapvogn", "grimster", "")
__maintainer__ = getattr(
    supybot.authors,
    "klapvogn",
    supybot.Author("klapvogn", "klapvogn", "klapvogn@proton.me"),
)

# This is a dictionary mapping supybot.Author instances to lists of
# contributions.
__contributors__ = {}

# Make the shared predb_common.py (in the parent plugins dir) importable
import os, sys
_plugins_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _plugins_dir not in sys.path:
    sys.path.insert(0, _plugins_dir)

from . import config
from . import plugin
from importlib import reload
reload(plugin)

Class = plugin.Class
configure = config.configure
