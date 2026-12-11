import scrapy
import csv
from datetime import datetime
from scrapy.selector import Selector
from slickdeals.items import SlickdealsItem


class SlickDealsSpider(scrapy.Spider):
    name = "slickdeals"
    url = "https://slickdeals.net/"

    def start_requests(self):
        yield scrapy.Request(self.url, callback=self.parse)

    def parse(self, response):
        deal_items = Selector(response).xpath('//div[@class="dealCard"]')
        deals = []
        print(f"Found {len(deal_items)} deals")
        for index, item in enumerate(deal_items):
            slickdeal_item = SlickdealsItem()
            slickdeal_item["store"] = item.xpath(
                './/a[contains(@class,"dealCard__storeLink")]/text()'
            ).get()
            slickdeal_item["store_address"] = slickdeal_item["store"] + " ABC"
            slickdeal_item["title"] = item.xpath(
                './/a[contains(@class,"dealCard__title")]/text()'
            ).get()
            slickdeal_item["title_link"] = item.xpath(
                './/a[contains(@class,"dealCard__title")]/@href'
            ).get()
            slickdeal_item["deal_price"] = item.xpath(
                './/span[contains(@class,"dealCard__price")]/text()'
            ).get()
            slickdeal_item["original_price"] = item.xpath(
                './/span[contains(@class,"dealCard__originalPrice")]/text()'
            ).get()
            slickdeal_item["deal_finder"] = item.xpath(
                './/figcaption[contains(@class,"dealCard__userInfoCaption")]/text()'
            ).get()
            slickdeal_item["vote_count"] = item.xpath(
                './/span[contains(@class, "dealCardSocialControls__voteCount")]/text()'
            ).get()
            slickdeal_item["comment_count"] = item.xpath(
                './/span[contains(@class, "dealCardSocialControls__commentsCount")]/text()'
            ).get()
            slickdeal_item["date"] = int(datetime.now().strftime("%Y%m%d"))
            slickdeal_item["hour"] = int(datetime.now().strftime("%H"))
            # print(store, deal_finder, title, title_link, deal_price, original_price, vote_count, comment_count)
            if slickdeal_item["title_link"] is not None:
                detail_link = self.url[:-1] + slickdeal_item["title_link"]
                request = scrapy.Request(
                    detail_link,
                    callback=self.parse_detail,
                )
                request.meta["slickdeal_item"] = slickdeal_item
                yield request
            else:
                yield slickdeal_item

    def parse_detail(self, response):
        slickdeal_item = response.meta["slickdeal_item"]
        slickdeal_item["views"] = response.xpath(
            './/span[@class="dealDetailsMainBlock__views"]/text()'
        ).get()
        slickdeal_item["editors_note"] = "".join(
            response.xpath(
                './/div[@class="dealDetailsRawHtml dealDetailsTab__editorNotes"]//text()'
            ).extract()
        )
        yield slickdeal_item
