# Define here the models for your scraped items
#
# See documentation in:
# https://docs.scrapy.org/en/latest/topics/items.html

import scrapy


class SlickdealsItem(scrapy.Item):
    # define the fields for your item here like:
    # name = scrapy.Field()
    store = scrapy.Field()
    store_address = scrapy.Field()
    title = scrapy.Field()
    title_link = scrapy.Field()
    deal_price = scrapy.Field()
    original_price = scrapy.Field()
    deal_finder = scrapy.Field()
    vote_count = scrapy.Field()
    comment_count = scrapy.Field()
    views = scrapy.Field()
    editors_note = scrapy.Field()
    description = scrapy.Field()
    date = scrapy.Field()
    hour = scrapy.Field()
