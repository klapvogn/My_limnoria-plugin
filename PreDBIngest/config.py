"""Configuration for PreDBIngest."""

from supybot import conf, registry


def configure(advanced):
    from supybot.questions import something  # noqa: F401
    conf.registerPlugin('PreDBIngest', True)


PreDBIngest = conf.registerPlugin('PreDBIngest')

conf.registerGlobalValue(PreDBIngest, 'adminNick',
    registry.String('klapvogn', """Nick allowed to use admin-only commands."""))

conf.registerGlobalValue(PreDBIngest, 'autoDiscogs',
    registry.Boolean(True, """Automatically look up Discogs URLs for new music releases."""))

conf.registerGlobalValue(PreDBIngest, 'PreannounceChannel',
    registry.String('#omgwtfnzbs.pre', """Channel on the 'omg' network for PRE / nuke announcements."""))

conf.registerGlobalValue(PreDBIngest, 'InfoannounceChannel',
    registry.String('#omgwtfnzbs.info', """Channel on the 'omg' network for INFO / URL / GENRE announcements."""))
