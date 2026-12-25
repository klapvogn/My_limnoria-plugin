"""Configuration for PreDBQuery."""

from supybot import conf, registry


def configure(advanced):
    conf.registerPlugin('PreDBQuery', True)


PreDBQuery = conf.registerPlugin('PreDBQuery')

conf.registerGlobalValue(PreDBQuery, 'adminNick',
    registry.String('klapvogn', """Nick allowed to use admin-only commands (+unixtime, +chgsec, +move*, +deletenuke)."""))
