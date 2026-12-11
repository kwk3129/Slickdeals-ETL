import scrapy
import csv
from datetime import datetime
from scrapy.selector import Selector
from slickdeals.items import SlickdealsItem
import re
import json
import string


class SlickDealsSpider(scrapy.Spider):
    CLEANR = re.compile("<.*?>")
    name = "slickdeals"
    url = "https://slickdeals.net/"
    
    def clean_text(self, text):
        """Clean text by removing control characters and ensuring it's valid for JSON."""
        if text is None:
            return ""
        # Remove control characters (ASCII 0-31 except tab, newline, carriage return)
        # Also remove DEL (127) and other problematic characters
        cleaned = ''.join(
            char for char in text 
            if (ord(char) >= 32 and ord(char) != 127) or char in '\n\r\t'
        )
        # Normalize whitespace: replace newlines, tabs, and multiple spaces with single space
        cleaned = ' '.join(cleaned.split())
        return cleaned

    def start_requests(self):
        yield scrapy.Request(self.url, callback=self.parse)

    def parse(self, response):
        deal_items = Selector(response).xpath('//div[@class="dealCard"]')
        deals = []
        print(f"Found {len(deal_items)} deals")
        for index, item in enumerate(deal_items):
            slickdeal_item = SlickdealsItem()
            store = item.xpath(
                './/a[contains(@class,"dealCard__storeLink")]/text()'
            ).get()
            slickdeal_item["store"] = self.clean_text(store)
            slickdeal_item["store_address"] = self.clean_text(store) + " ABC" if store else "ABC"
            title = item.xpath(
                './/a[contains(@class,"dealCard__title")]/text()'
            ).get()
            slickdeal_item["title"] = self.clean_text(title)
            title_link = item.xpath(
                './/a[contains(@class,"dealCard__title")]/@href'
            ).get()
            slickdeal_item["title_link"] = title_link  # URL doesn't need cleaning
            deal_price = item.xpath(
                './/span[contains(@class,"dealCard__price")]/text()'
            ).get()
            slickdeal_item["deal_price"] = self.clean_text(deal_price)
            original_price = item.xpath(
                './/span[contains(@class,"dealCard__originalPrice")]/text()'
            ).get()
            slickdeal_item["original_price"] = self.clean_text(original_price)
            deal_finder = item.xpath(
                './/figcaption[contains(@class,"dealCard__userInfoCaption")]/text()'
            ).get()
            slickdeal_item["deal_finder"] = self.clean_text(deal_finder)
            vote_count = item.xpath(
                './/span[contains(@class, "dealCardSocialControls__voteCount")]/text()'
            ).get()
            slickdeal_item["vote_count"] = self.clean_text(vote_count)
            comment_count = item.xpath(
                './/span[contains(@class, "dealCardSocialControls__commentsCount")]/text()'
            ).get()
            slickdeal_item["comment_count"] = self.clean_text(comment_count)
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
        views = response.xpath(
            './/span[@class="dealDetailsMainBlock__views"]/text()'
        ).get()
        slickdeal_item["views"] = self.clean_text(views) if views else None

        editors_note = "".join(
            response.xpath(
                './/div[@class="dealDetailsRawHtml dealDetailsTab__editorNotes"]//text()'
            ).extract()
        )
        editors_note = re.sub(self.CLEANR, "", editors_note)
        slickdeal_item["editors_note"] = self.clean_text(editors_note)
        description = "".join(
            response.xpath(
                './/div[@class="dealDetailsRawHtml dealDetailsTab__bodyHtml"]//text()'
            ).extract()
        )
        description = re.sub(self.CLEANR, "", description)
        slickdeal_item["description"] = self.clean_text(description)
        yield slickdeal_item
