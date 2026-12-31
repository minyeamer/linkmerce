"""데이터 추출(Extract) 테스트: `Extractor` 동작 검증
- 실행: `pytest src/tests/test_extract.py -m extract -v -s`
    - 특정 도메인의 테스트만 실행 시 마크를 추가한다: `-m \"extract and domain\" `
- 결과: `src/tests/results/` 하위의 모듈 경로와 대응되는 위치에 `Extractor.extract` 메서드 반환 값을 저장한다.
"""
from __future__ import annotations

import pytest

from typing import TYPE_CHECKING
import datetime as dt

if TYPE_CHECKING:
    from typing import Callable
    from linkmerce.utils.nested import KeyPath
    YamlReader = Callable[[KeyPath], dict]

pytestmark = pytest.mark.extract


###################################################################
############################## Cafe24 #############################
###################################################################

@pytest.mark.cafe24
class TestCafe24:
    """카페24 API 데이터 추출 테스트.
    - cafe24.api.product.Product
    - cafe24.api.product.Variant
    - cafe24.api.product.Category
    - cafe24.api.order.Order
    - cafe24.api.order.OrderDetail
    - cafe24.api.order.OrderChange
    """

    def credentials(self, reader: YamlReader) -> dict:
        return reader("cafe24.api.0")

    def test_product(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """카페24 Admin API로 상품 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.cafe24.api.product.extract import Product
        _configs = options("cafe24.api.product")
        Product(
            configs = self.credentials(credentials),
            parser = dump_extract(Product, format="json"),
        ).extract(
            product_name = _configs.get("product_name"),
            display = _configs.get("display", None),
            selling = _configs.get("selling", None),
            shop_no = _configs.get("shop_no", 1),
            embed = _configs.get("embed", None),
        )

    def test_product_variant(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """카페24 Admin API로 상품번호별 상품 품목 목록을 수집하는 테스트."""
        from linkmerce.core.cafe24.api.product.extract import Variant
        _configs = configs("cafe24.api.product_variant")
        Variant(
            configs = self.credentials(credentials),
            parser = dump_extract(Variant, format="json"),
        ).extract(
            product_no = _configs["product_no"],
            shop_no = _configs.get("shop_no", 1),
            embed = _configs.get("embed", None),
        )

    def test_category(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """카페24 Admin API로 상품분류 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.cafe24.api.product.extract import Category
        _configs = options("cafe24.api.category")
        Category(
            configs = self.credentials(credentials),
            parser = dump_extract(Category, format="json"),
        ).extract(
            category_depth = _configs.get("category_depth"),
            parent_category_no = _configs.get("parent_category_no"),
            shop_no = _configs.get("shop_no", 1),
        )

    def test_order(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """카페24 Admin API로 주문 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.cafe24.api.order.extract import Order
        _configs = options("cafe24.api.order")
        Order(
            configs = self.credentials(credentials),
            parser = dump_extract(Order, format="json"),
        ).extract(
            start_datetime = _configs.get("start_datetime", f"{yesterday}T00:00:00+09:00"),
            end_datetime = _configs.get("end_datetime", ":end_of_day:"),
            date_type = _configs.get("date_type", "order_date"),
            order_status = _configs.get("order_status", None),
            shop_no = _configs.get("shop_no", 1),
            embed = _configs.get("embed", None),
        )

    def test_order_detail(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """카페24 Admin API로 주문번호별 주문 상세 내역 조회 결과를 수집하는 테스트."""
        from linkmerce.core.cafe24.api.order.extract import OrderDetail
        _configs = configs("cafe24.api.order_detail")
        OrderDetail(
            configs = self.credentials(credentials),
            parser = dump_extract(OrderDetail, format="json"),
        ).extract(
            order_id = _configs["order_id"],
            shop_no = _configs.get("shop_no", 1),
            embed = _configs.get("embed", None),
        )

    def test_order_change(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """카페24 Admin API로 품목별 상태 변경 주문 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.cafe24.api.order.extract import OrderChange
        _configs = options("cafe24.api.order_change")
        OrderChange(
            configs = self.credentials(credentials),
            parser = dump_extract(OrderChange, format="json"),
        ).extract(
            start_datetime = _configs.get("start_datetime", f"{yesterday}T00:00:00+09:00"),
            end_datetime = _configs.get("end_datetime", ":end_of_day:"),
            shop_no = _configs.get("shop_no", 1),
        )


###################################################################
################################ CJ ###############################
###################################################################

@pytest.mark.cj_logistics
class TestCjLogistics:
    """CJ대한통운 eFLEXs 데이터 추출 테스트.
    - cj.eflexs.invoice.Invoice
    - cj.eflexs.stock.Stock
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("cj.eflexs")
        return {
            "userid": _credentials["userid"],
            "passwd": _credentials["passwd"],
            "mail_info": _credentials["mail_info"],
        }

    def test_invoice(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """CJ대한통운 eFLEXs 고객매출확인 메뉴의 운송장 상세 내역을 조회하는 테스트."""
        from linkmerce.core.cj.eflexs.invoice.extract import Invoice
        _configs = configs("cj.eflexs.invoice")
        Invoice(
            configs = self.credentials(credentials),
            parser = dump_extract(Invoice, format="json"),
        ).extract(
            customer_id = _configs["customer_id"],
            bill_ym = _configs["bill_ym"],
        )

    @pytest.mark.skip
    def test_stock(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """CJ대한통운 eFLEXs 상세재고조회 메뉴의 재고 내역을 조회하는 테스트."""
        from linkmerce.core.cj.eflexs.stock.extract import Stock
        _configs = configs("cj.eflexs.stock")
        Stock(
            configs = self.credentials(credentials),
            parser = dump_extract(Stock, format="json"),
        ).extract(
            customer_id = _configs["customer_id"],
        )


###################################################################
########################### Coupang Ads ###########################
###################################################################

@pytest.mark.coupang_ads
class TestCoupangAds:
    """쿠팡 광고센터 데이터 추출 테스트.
    - coupang.advertising.management.Campaign
    - coupang.advertising.management.Creative
    - coupang.advertising.report.ProductAdReport
    - coupang.advertising.report.NewCustomerAdReport
    """

    def cookies(self, reader: YamlReader) -> str:
        return reader("coupang.advertising.0")["cookies"]

    def test_campaign(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 광고센터 캠페인 목록을 조회하는 테스트."""
        from linkmerce.core.coupang.advertising.management.extract import Campaign
        _configs = options("coupang.advertising.campaign")
        Campaign(
            cookies = self.cookies(credentials),
            parser = dump_extract(Campaign, format="txt"),
        ).extract(
            goal_type = _configs.get("goal_type", "SALES"),
            is_deleted = _configs.get("is_deleted", False),
        )

    @pytest.mark.skip
    def test_creative(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 광고센터 신규 구매 고객 확보(NCA) 캠페인의 소재 정보를 조회하는 테스트."""
        from linkmerce.core.coupang.advertising.management.extract import Creative
        _configs = configs("coupang.advertising.creative")
        Creative(
            cookies = self.cookies(credentials),
            parser = dump_extract(Creative, format="json", map_index="$campaign_id"),
        ).extract(
            campaign_id = _configs["campaign_id"],
        )

    def test_product_adreport(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """쿠팡 매출 성장 광고 보고서를 생성 및 다운로드하는 테스트."""
        from linkmerce.core.coupang.advertising.report.extract import ProductAdReport
        _configs = options("coupang.advertising.product_adreport")
        ProductAdReport(
            cookies = self.cookies(credentials),
            parser = dump_extract(ProductAdReport, format="xlsx"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "daily"),
            report_level = _configs.get("report_level", "vendorItem"),
            campaign_ids = _configs.get("campaign_ids", list()),
            wait_seconds = _configs.get("wait_seconds", 60),
            wait_interval = _configs.get("wait_interval", 1),
        )

    @pytest.mark.skip
    def test_new_customer_adreport(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """쿠팡 신규 구매 고객 확보 광고 보고서를 생성 및 다운로드하는 테스트."""
        from linkmerce.core.coupang.advertising.report.extract import NewCustomerAdReport
        _configs = options("coupang.advertising.new_customer_adreport")
        NewCustomerAdReport(
            cookies = self.cookies(credentials),
            parser = dump_extract(NewCustomerAdReport, format="xlsx"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "daily"),
            report_level = _configs.get("report_level", "vendorItem"),
            campaign_ids = _configs.get("campaign_ids", list()),
            wait_seconds = _configs.get("wait_seconds", 60),
            wait_interval = _configs.get("wait_interval", 1),
        )


###################################################################
########################### Coupang API ###########################
###################################################################

@pytest.mark.coupang_api
class TestCoupangApi:
    """쿠팡 Open API 데이터 추출 테스트.
    - coupang.api.product.Product
    - coupang.api.product.ProductDetail
    - coupang.api.product.Inventory
    - coupang.api.product.Category
    - coupang.api.order.Order
    - coupang.api.order.OrderDetail
    - coupang.api.settlement.RevenueHistory
    - coupang.api.claim.ReturnRequest
    - coupang.api.claim.ReturnRequestDetail
    - coupang.api.claim.ReturnWithdraw
    - coupang.api.claim.ExchangeRequest
    - coupang.api.rocket_growth.Inventory
    - coupang.api.rocket_growth.Order
    - coupang.api.rocket_growth.OrderDetail
    """

    def credentials(self, reader: YamlReader) -> dict:
        return reader("coupang.api.0")

    def test_product(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Open API로 상품 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.coupang.api.product.extract import Product
        _configs = options("coupang.api.product")
        Product(
            configs = self.credentials(credentials),
            parser = dump_extract(Product, format="json"),
        ).extract(
            business_type = _configs.get("business_type", None),
            seller_product_id = _configs.get("seller_product_id", None),
            seller_product_name = _configs.get("seller_product_name", None),
            status = _configs.get("status", None),
            manufacture = _configs.get("manufacture", None),
            created_at = _configs.get("created_at", None),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_product_detail(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Open API로 상품의 상세 정보를 수집하는 테스트."""
        from linkmerce.core.coupang.api.product.extract import ProductDetail
        _configs = configs("coupang.api.product_detail")
        ProductDetail(
            configs = self.credentials(credentials),
            parser = dump_extract(ProductDetail, format="json"),
        ).extract(
            seller_product_id = _configs["seller_product_id"],
            max_retries = _configs.get("max_retries", 5),
        )

    def test_inventory(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Open API로 옵션의 수량, 가격, 판매상태를 수집하는 테스트."""
        from linkmerce.core.coupang.api.product.extract import Inventory
        _configs = configs("coupang.api.inventory")
        Inventory(
            configs = self.credentials(credentials),
            parser = dump_extract(Inventory, format="json"),
        ).extract(
            vendor_item_id = _configs["vendor_item_id"],
            max_retries = _configs.get("max_retries", 5),
        )

    def test_category(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Open API로 전체 카테고리 조회 결과를 수집하는 테스트."""
        from linkmerce.core.coupang.api.product.extract import Category
        _configs = options("coupang.api.category")
        Category(
            configs = self.credentials(credentials),
            parser = dump_extract(Category, format="json"),
        ).extract(max_retries=_configs.get("max_retries", 5))

    def test_order(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """쿠팡 Open API로 마켓플레이스 발주서 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.coupang.api.order.extract import Order
        _configs = options("coupang.api.order")
        Order(
            configs = self.credentials(credentials),
            parser = dump_extract(Order, format="json"),
        ).extract(
            start_datetime = _configs.get("start_datetime", f"{yesterday}T00:00+09:00"),
            end_datetime = _configs.get("end_datetime", ":end_of_day:"),
            status = _configs.get("status", "FINAL_DELIVERY"),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_order_detail(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Open API로 마켓플레이스 발주서 단건 조회 결과를 수집하는 테스트."""
        from linkmerce.core.coupang.api.order.extract import OrderDetail
        _configs = configs("coupang.api.order_detail")
        OrderDetail(
            configs = self.credentials(credentials),
            parser = dump_extract(OrderDetail, format="json"),
        ).extract(
            query_id = _configs["query_id"],
            query_type = _configs.get("query_type", "order_id"),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_return_request(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """쿠팡 Open API로 마켓플레이스 반품 및 취소 요청 목록을 수집하는 테스트."""
        from linkmerce.core.coupang.api.claim.extract import ReturnRequest
        _configs = options("coupang.api.return_request")
        ReturnRequest(
            configs = self.credentials(credentials),
            parser = dump_extract(ReturnRequest, format="json"),
        ).extract(
            start_datetime = _configs.get("start_datetime", f"{yesterday}T00:00"),
            end_datetime = _configs.get("end_datetime", ":end_of_day:"),
            cancel_type = _configs.get("cancel_type", "ALL"),
            status = _configs.get("status", "ALL"),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_return_request_detail(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Open API로 마켓플레이스 반품 요청 단건을 수집하는 테스트."""
        from linkmerce.core.coupang.api.claim.extract import ReturnRequestDetail
        _configs = configs("coupang.api.return_request_detail")
        ReturnRequestDetail(
            configs = self.credentials(credentials),
            parser = dump_extract(ReturnRequestDetail, format="json"),
        ).extract(
            receipt_id = _configs["receipt_id"],
            max_retries = _configs.get("max_retries", 5),
        )

    def test_return_withdraw(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """쿠팡 Open API로 마켓플레이스 반품 철회 이력을 수집하는 테스트."""
        from linkmerce.core.coupang.api.claim.extract import ReturnWithdraw
        _configs = options("coupang.api.return_withdraw")
        ReturnWithdraw(
            configs = self.credentials(credentials),
            parser = dump_extract(ReturnWithdraw, format="json"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_exchange_request(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """쿠팡 Open API로 마켓플레이스 교환 요청 목록을 수집하는 테스트."""
        from linkmerce.core.coupang.api.claim.extract import ExchangeRequest
        _configs = options("coupang.api.exchange_request")
        ExchangeRequest(
            configs = self.credentials(credentials),
            parser = dump_extract(ExchangeRequest, format="json"),
        ).extract(
            start_datetime = _configs.get("start_datetime", f"{yesterday}T00:00:00"),
            end_datetime = _configs.get("end_datetime", ":end_of_day:"),
            status = _configs.get("status", None),
            order_id = _configs.get("order_id", None),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_revenue_history(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """쿠팡 Open API로 매출내역을 수집하는 테스트."""
        from linkmerce.core.coupang.api.settlement.extract import RevenueHistory
        _configs = options("coupang.api.revenue_history")
        RevenueHistory(
            configs = self.credentials(credentials),
            parser = dump_extract(RevenueHistory, format="json"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_rocket_inventory(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Open API로 로켓창고 재고 조회 결과를 수집하는 테스트."""
        from linkmerce.core.coupang.api.rocket_growth.extract import Inventory
        _configs = configs("coupang.api.rocket_inventory")
        Inventory(
            configs = self.credentials(credentials),
            parser = dump_extract(Inventory, format="json"),
        ).extract(
            vendor_item_id = _configs["vendor_item_id"],
            max_retries = _configs.get("max_retries", 5),
        )

    def test_rocket_order(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """쿠팡 Open API로 로켓그로스 주문 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.coupang.api.rocket_growth.extract import Order
        _configs = options("coupang.api.rocket_order")
        Order(
            configs = self.credentials(credentials),
            parser = dump_extract(Order, format="json"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":next_start_date:"),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_rocket_order_detail(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Open API로 로켓그로스 주문 단건 조회 결과를 수집하는 테스트."""
        from linkmerce.core.coupang.api.rocket_growth.extract import OrderDetail
        _configs = configs("coupang.api.rocket_order_detail")
        OrderDetail(
            configs = self.credentials(credentials),
            parser = dump_extract(OrderDetail, format="json"),
        ).extract(
            order_id = _configs["order_id"],
            max_retries = _configs.get("max_retries", 5),
        )


###################################################################
######################### Coupang Wing ############################
###################################################################

@pytest.mark.coupang_wing
class TestCoupangWing:
    """쿠팡 Wing 데이터 추출 테스트.
    - coupang.wing.product.ProductOption
    - coupang.wing.product.ProductDetail
    - coupang.wing.product.ProductDownload
    - coupang.wing.product.RocketInventory
    - coupang.wing.settlement.RocketSettlement
    - coupang.wing.settlement.RocketSettlementDownload
    """

    def cookies(self, reader: YamlReader) -> str:
        return reader("coupang.wing.0")["cookies"]

    def test_product_option(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Wing 상품 목록을 조회하는 테스트."""
        from linkmerce.core.coupang.wing.product.extract import ProductOption
        _configs = options("coupang.wing.product_option")
        ProductOption(
            cookies = self.cookies(credentials),
            parser = dump_extract(ProductOption, format="json"),
        ).extract(
            is_deleted = _configs.get("is_deleted", False),
        )

    def test_product_detail(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Wing 상품의 상세 정보를 조회하는 테스트."""
        from linkmerce.core.coupang.wing.product.extract import ProductDetail
        _configs = configs("coupang.wing.product_detail")
        ProductDetail(
            cookies = self.cookies(credentials),
            parser = dump_extract(ProductDetail, format="json", map_index="$vendor_inventory_id"),
        ).extract(
            vendor_inventory_id = _configs["vendor_inventory_id"],
        )

    @pytest.mark.skip
    def test_product_download(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 Wing 상품 목록을 엑셀로 다운로드하는 테스트."""
        from linkmerce.core.coupang.wing.product.extract import ProductDownload
        _configs = options("coupang.wing.product_download")
        ProductDownload(
            cookies = self.cookies(credentials),
            parser = dump_extract(ProductDownload, format="xlsx"),
        ).extract(
            request_type = _configs.get("request_type", "VENDOR_INVENTORY_ITEM"),
            fields = _configs.get("fields", list()),
            is_deleted = _configs.get("is_deleted", False),
            wait_seconds = _configs.get("wait_seconds", 60),
            wait_interval = _configs.get("wait_interval", 1),
        )

    def test_rocket_inventory(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """쿠팡 로켓그로스 재고현황을 조회하는 테스트."""
        from linkmerce.core.coupang.wing.product.extract import RocketInventory
        _configs = options("coupang.wing.rocket_inventory")
        RocketInventory(
            cookies = self.cookies(credentials),
            parser = dump_extract(RocketInventory, format="json"),
        ).extract(
            hidden_status = _configs.get("hidden_status"),
        )

    def test_rocket_settlement(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, days_ago: Callable):
        """쿠팡 로켓그로스 정산현황의 정산 리포트 목록을 조회하는 테스트."""
        from linkmerce.core.coupang.wing.settlement.extract import RocketSettlement
        _configs = options("coupang.wing.rocket_settlement")
        RocketSettlement(
            cookies = self.cookies(credentials),
            parser = dump_extract(RocketSettlement, format="json"),
        ).extract(
            start_date = _configs.get("start_date", days_ago(7)),
            end_date = _configs.get("end_date", days_ago(1)),
            date_type = _configs.get("date_type", "SALES"),
        )

    def test_rocket_settlement_download(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, days_ago: Callable):
        """쿠팡 로켓그로스 정산현황의 정산 리포트를 엑셀로 다운로드하는 테스트."""
        from linkmerce.core.coupang.wing.settlement.extract import RocketSettlementDownload
        _configs = options("coupang.wing.rocket_settlement_download")
        RocketSettlementDownload(
            cookies = self.cookies(credentials),
            parser = dump_extract(RocketSettlementDownload, format="xlsx", map_index="$report_type"),
        ).extract(
            start_date = _configs.get("start_date", days_ago(7)),
            end_date = _configs.get("end_date", days_ago(1)),
            date_type = _configs.get("date_type", "SALES"),
            wait_seconds = _configs.get("wait_seconds", 60),
            wait_interval = _configs.get("wait_interval", 1),
            progress = _configs.get("progress", False),
        )


###################################################################
############################## Dable ##############################
###################################################################

@pytest.mark.dable
class TestDable:
    """데이블 API 데이터 추출 테스트.
    - dable.api.report.DailyReport
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("dable.api")
        return {
            "api_key": _credentials["api_key"],
            "client_name": _credentials["client_name"],
        }

    def test_report(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """데이블 광고 보고서를 조회하는 테스트."""
        from linkmerce.core.dable.api.report.extract import DailyReport
        _configs = options("dable.api.report")
        DailyReport(
            configs = self.credentials(credentials),
            parser = dump_extract(DailyReport, format="json"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            group_by_campaign = True,
        )


###################################################################
##################### Ebay - AUCTION Adcenter #####################
###################################################################

@pytest.mark.ebay_ad
class TestAuctionAd:
    """AUCTION 광고센터 데이터 추출 테스트.
    - ebay.ad.report.AiReport
    - ebay.ad.report.CpcReport
    """

    def cookies(self, reader: YamlReader) -> str:
        return reader("ebay.ad")["cookies"]

    def test_ai_report(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """AUCTION 광고센터 AI 매출형 상품별 리포트를 조회하는 테스트."""
        from linkmerce.core.ebay.ad.report.extract import AiReport
        _configs = configs("ebay.ad.ai_report")
        AiReport(
            cookies = self.cookies(credentials),
            parser = dump_extract(AiReport, format="json"),
        ).extract(
            master_id = _configs["master_id"],
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
        )

    def test_cpc_report(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """AUCTION 광고센터 파워클릭 상품별 리포트를 조회하는 테스트."""
        from linkmerce.core.ebay.ad.report.extract import CpcReport
        _configs = configs("ebay.ad.cpc_report")
        CpcReport(
            cookies = self.cookies(credentials),
            parser = dump_extract(CpcReport, format="json"),
        ).extract(
            master_id = _configs["master_id"],
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
        )


###################################################################
##################### Ebay - Gmarket Adcenter #####################
###################################################################

@pytest.mark.ebay_adcenter
class TestGmarketAdc:
    """Gmarket 광고센터 데이터 추출 테스트.
    - ebay.adcenter.management.CampaignGroup
    - ebay.adcenter.management.Campaign
    - ebay.adcenter.management.Adgroup
    - ebay.adcenter.report.Report
    - ebay.adcenter.report.ReportDownload
    """

    def cookies(self, reader: YamlReader) -> str:
        return reader("ebay.adcenter")["cookies"]

    def test_campaign_group(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """Gmarket 광고센터 캠페인 그룹 목록을 조회하는 테스트."""
        from linkmerce.core.ebay.adcenter.management.extract import CampaignGroup
        _configs = options("ebay.adcenter.campaign_group")
        CampaignGroup(
            cookies = self.cookies(credentials),
            parser = dump_extract(CampaignGroup, format="txt"),
        ).extract(
            start_date = _configs.get("start_date", ":today:"),
            end_date = _configs.get("end_date", ":start_date:"),
        )

    def test_campaign(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """Gmarket 광고센터 캠페인 목록을 조회하는 테스트."""
        from linkmerce.core.ebay.adcenter.management.extract import Campaign
        _configs = configs("ebay.adcenter.campaign")
        Campaign(
            cookies = self.cookies(credentials),
            parser = dump_extract(Campaign, format="txt"),
        ).extract(
            campaign_group_id = _configs["campaign_group_id"],
            start_date = _configs.get("start_date", ":today:"),
            end_date = _configs.get("end_date", ":start_date:"),
        )

    def test_adgroup(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """Gmarket 광고센터 광고그룹 목록을 조회하는 테스트."""
        from linkmerce.core.ebay.adcenter.management.extract import Adgroup
        _configs = configs("ebay.adcenter.adgroup")
        Adgroup(
            cookies = self.cookies(credentials),
            parser = dump_extract(Adgroup, format="txt"),
        ).extract(
            campaign_id = _configs["campaign_id"],
            start_date = _configs.get("start_date", ":today:"),
            end_date = _configs.get("end_date", ":start_date:"),
        )

    def test_report(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """Gmarket 광고센터 상세 리포트를 조회하는 테스트."""
        from linkmerce.core.ebay.adcenter.report.extract import Report
        _configs = options("ebay.adcenter.report")
        Report(
            cookies = self.cookies(credentials),
            parser = dump_extract(Report, format="txt"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            report_type = _configs.get("report_type", "product"),
            aggregate_type = _configs.get("aggregate_type", "daily"),
        )

    def test_report_download(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """Gmarket 광고센터 상세 리포트를 엑셀로 다운로드하는 테스트."""
        from linkmerce.core.ebay.adcenter.report.extract import ReportDownload
        _configs = options("ebay.adcenter.report_download")
        ReportDownload(
            cookies = self.cookies(credentials),
            parser = dump_extract(ReportDownload, format="xlsx"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            report_type = _configs.get("report_type", "product"),
            aggregate_type = _configs.get("aggregate_type", "daily"),
        )


###################################################################
######################### Ebay - ESM PLUS #########################
###################################################################

@pytest.mark.ebay_esmplus
class TestEsmPlus:
    """ESM PLUS 데이터 추출 테스트.
    - ebay.esmplus.item.Item
    - ebay.esmplus.order.Order
    """

    def cookies(self, reader: YamlReader) -> str:
        return reader("ebay.esmplus.0")["cookies"]

    def test_item(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """ESM PLUS 상품 목록을 조회하는 테스트."""
        from linkmerce.core.ebay.esmplus.item.extract import Item
        _configs = options("ebay.esmplus.item")
        Item(
            cookies = self.cookies(credentials),
            parser = dump_extract(Item, format="json"),
        ).extract(
            product_id = _configs.get("product_id", str()),
            keyword = _configs.get("keyword", str()),
            sell_status = _configs.get("sell_status", list()),
        )

    def test_order(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """ESM PLUS 주문 내역을 조회하는 테스트."""
        from linkmerce.core.ebay.esmplus.order.extract import Order
        _configs = options("ebay.esmplus.order")
        Order(
            cookies = self.cookies(credentials),
            parser = dump_extract(Order, format="json"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            search_key = _configs.get("search_key", "ON"),
            search_value = _configs.get("search_value", str()),
        )


###################################################################
############################ Ecount ###############################
###################################################################

@pytest.mark.ecount
class TestEcount:
    """이카운트 API 데이터 추출 테스트.
    - ecount.api.inventory.Inventory
    - ecount.api.product.Product
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("ecount.api")
        return {
            "com_code": _credentials["com_code"],
            "userid": _credentials["userid"],
            "api_key": _credentials["api_key"],
        }

    def test_inventory(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """이카운트 재고현황을 조회하는 테스트."""
        from linkmerce.core.ecount.api.inventory.extract import Inventory
        _configs = options("ecount.api.inventory")
        Inventory(
            configs = self.credentials(credentials),
            parser = dump_extract(Inventory, format="json"),
        ).extract(
            base_date = _configs.get("base_date", ":today:"),
            warehouse_code = _configs.get("warehouse_code"),
            product_code = _configs.get("product_code"),
            zero_yn = _configs.get("zero_yn", False),
            balanced_yn = _configs.get("balanced_yn", False),
            deleted_yn = _configs.get("deleted_yn", False),
            safe_yn = _configs.get("safe_yn", False),
        )

    def test_product(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """이카운트 품목등록 리스트를 조회하는 테스트."""
        from linkmerce.core.ecount.api.product.extract import Product
        _configs = options("ecount.api.product")
        Product(
            configs = self.credentials(credentials),
            parser = dump_extract(Product, format="json"),
        ).extract(
            product_code = _configs.get("product_code"),
            comma_yn = _configs.get("comma_yn", False),
        )


###################################################################
########################## Google Ads #############################
###################################################################

@pytest.mark.google_ads
class TestGoogleAds:
    """구글 광고 API 데이터 추출 테스트.
    - google.api.ads.Campaign
    - google.api.ads.AdGroup
    - google.api.ads.Ad
    - google.api.ads.Insight
    - google.api.ads.Asset
    - google.api.ads.AssetView
    """

    def credentials(self, reader: YamlReader, service_account: dict) -> dict:
        _credentials = reader("google.ads_api.0")
        return {
            "customer_id": _credentials["customer_id"],
            "manager_id": _credentials["manager_id"],
            "developer_token": _credentials["developer_token"],
            "service_account": _credentials.get("service_account", service_account),
        }

    def test_campaign(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, service_account: dict):
        """구글 광고 캠페인 보고서를 조회하는 테스트."""
        from linkmerce.core.google.api.ads.extract import Campaign
        _configs = options("google.api.campaign")
        Campaign(
            configs = self.credentials(credentials, service_account),
            parser = dump_extract(Campaign, format="json"),
        ).extract(
            start_date = _configs.get("start_date"),
            end_date = _configs.get("end_date"),
            date_range = _configs.get("date_range", "LAST_30_DAYS"),
            fields = _configs.get("fields", list()),
        )

    def test_ad_group(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, service_account: dict):
        """구글 광고그룹 보고서를 조회하는 테스트."""
        from linkmerce.core.google.api.ads.extract import AdGroup
        _configs = options("google.api.ad_group")
        AdGroup(
            configs = self.credentials(credentials, service_account),
            parser = dump_extract(AdGroup, format="json"),
        ).extract(
            start_date = _configs.get("start_date"),
            end_date = _configs.get("end_date"),
            date_range = _configs.get("date_range", "LAST_30_DAYS"),
            fields = _configs.get("fields", list()),
        )

    def test_ad(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, service_account: dict):
        """구글 광고 소재 보고서를 조회하는 테스트."""
        from linkmerce.core.google.api.ads.extract import Ad
        _configs = options("google.api.ad")
        Ad(
            configs = self.credentials(credentials, service_account),
            parser = dump_extract(Ad, format="json"),
        ).extract(
            start_date = _configs.get("start_date"),
            end_date = _configs.get("end_date"),
            date_range = _configs.get("date_range", "LAST_30_DAYS"),
            fields = _configs.get("fields", list()),
        )

    def test_insight(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, service_account: dict):
        """구글 광고 소재 보고서를 날짜/기기별로 구분해 조회하는 테스트."""
        from linkmerce.core.google.api.ads.extract import Insight
        _configs = options("google.api.insight")
        Insight(
            configs = self.credentials(credentials, service_account),
            parser = dump_extract(Insight, format="json"),
        ).extract(
            start_date = _configs.get("start_date"),
            end_date = _configs.get("end_date"),
            date_freq = _configs.get("date_freq", 'D'),
            date_range = _configs.get("date_range", "LAST_30_DAYS"),
            fields = _configs.get("fields", list()),
        )

    def test_asset(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, service_account: dict):
        """구글 광고 애셋 보고서를 조회하는 테스트."""
        from linkmerce.core.google.api.ads.extract import Asset
        _configs = options("google.api.asset")
        Asset(
            configs = self.credentials(credentials, service_account),
            parser = dump_extract(Asset, format="json"),
        ).extract(
            fields = _configs.get("fields", list()),
        )

    def test_asset_view(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, service_account: dict):
        """구글 광고 소재-애셋 관계를 조회하는 테스트."""
        from linkmerce.core.google.api.ads.extract import AssetView
        _configs = options("google.api.asset_view")
        AssetView(
            configs = self.credentials(credentials, service_account),
            parser = dump_extract(AssetView, format="json"),
        ).extract(
            start_date = _configs.get("start_date"),
            end_date = _configs.get("end_date"),
            date_freq = _configs.get("date_freq", 'D'),
            date_range = _configs.get("date_range", "LAST_30_DAYS"),
            fields = _configs.get("fields", list()),
        )


###################################################################
########################### Meta Ads ##############################
###################################################################

@pytest.mark.meta_ads
class TestMetaAds:
    """메타 광고 API 데이터 추출 테스트.
    - meta.api.ads.Campaigns
    - meta.api.ads.Adsets
    - meta.api.ads.Ads
    - meta.api.ads.Insights
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("meta.marketing_api.0")
        return {"access_token": _credentials["access_token"]}

    def test_campaigns(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """메타 광고 캠페인 보고서를 조회하는 테스트."""
        from linkmerce.core.meta.api.ads.extract import Campaigns
        _configs = options("meta.api.campaigns")
        Campaigns(
            configs = self.credentials(credentials),
            parser = dump_extract(Campaigns, format="json"),
        ).extract(
            start_date = _configs.get("start_date"),
            end_date = _configs.get("end_date"),
            account_ids = _configs.get("account_ids", list()),
            fields = _configs.get("fields", list()),
        )

    def test_adsets(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """메타 광고세트 보고서를 조회하는 테스트."""
        from linkmerce.core.meta.api.ads.extract import Adsets
        _configs = options("meta.api.adsets")
        Adsets(
            configs = self.credentials(credentials),
            parser = dump_extract(Adsets, format="json"),
        ).extract(
            start_date = _configs.get("start_date"),
            end_date = _configs.get("end_date"),
            account_ids = _configs.get("account_ids", list()),
            fields = _configs.get("fields", list()),
        )

    def test_ads(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """메타 광고 보고서를 조회하는 테스트."""
        from linkmerce.core.meta.api.ads.extract import Ads
        _configs = options("meta.api.ads")
        Ads(
            configs = self.credentials(credentials),
            parser = dump_extract(Ads, format="json"),
        ).extract(
            start_date = _configs.get("start_date"),
            end_date = _configs.get("end_date"),
            account_ids = _configs.get("account_ids", list()),
            fields = _configs.get("fields", list()),
        )

    def test_insights(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """메타 광고 성과 보고서를 날짜별로 조회하는 테스트."""
        from linkmerce.core.meta.api.ads.extract import Insights
        _configs = options("meta.api.insights")
        Insights(
            configs = self.credentials(credentials),
            parser = dump_extract(Insights, format="json"),
        ).extract(
            ad_level = _configs.get("ad_level", "ad"),
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "daily"),
            account_ids = _configs.get("account_ids", list()),
            fields = _configs.get("fields", list()),
        )


###################################################################
######################## Naver BrandConnect #######################
###################################################################

@pytest.mark.naver_connect
class TestNaverBrandConnect:
    """네이버 브랜드 커넥트 데이터 추출 테스트.
    - naver.brandconnect.sales.SalesPerformances
    """

    def cookies(self, reader: YamlReader) -> str:
        return reader("naver.brandconnect.0")["cookies"]

    def test_sales_performances(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """네이버 쇼핑 커넥트 상품별 판매 실적을 일별로 조회하는 테스트."""
        from linkmerce.core.naver.brandconnect.sales.extract import SalesPerformances
        _configs = configs("naver.brandconnect.sales_performances")
        SalesPerformances(
            cookies = self.cookies(credentials),
            parser = dump_extract(SalesPerformances, format="json", map_index="$space_id"),
        ).extract(
            space_id =_configs["space_id"],
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
        )


###################################################################
########################## Naver Main #############################
###################################################################

@pytest.mark.naver_search
class TestNaverSearch:
    """네이버 검색 결과 추출 테스트.
    - naver.main.search.Search
    - naver.main.search.SearchTab
    - naver.main.search.CafeArticle
    """

    @pytest.mark.skip
    def test_search(self, configs: YamlReader, dump_extract: Callable):
        """네이버 통합검색 결과를 스크래핑하여 HTML 소스코드를 추출하는 테스트."""
        from linkmerce.core.naver.main.search.extract import Search
        _configs = configs("naver.main.search")
        Search(
            parser = dump_extract(Search, format="html", map_index="$query"),
        ).extract(
            query = _configs["query"],
            mobile = _configs.get("mobile", True),
            parse_html = _configs.get("parse_html", False),
        )

    @pytest.mark.skip
    def test_search_tab(self, configs: YamlReader, dump_extract: Callable):
        """네이버 탭별 검색 결과를 스크래핑하여 HTML 소스코드를 추출하는 테스트."""
        from linkmerce.core.naver.main.search.extract import SearchTab
        _configs = configs("naver.main.search_tab")
        SearchTab(
            parser = dump_extract(SearchTab, format="html", map_index="$query"),
        ).extract(
            query = _configs["query"],
            tab_type = _configs.get("tab_type", "cafe"),
            mobile = _configs.get("mobile", True),
        )

    @pytest.mark.skip
    def test_cafe_article(self, configs: YamlReader, dump_extract: Callable):
        """네이버 카페 게시글을 조회하는 테스트."""
        from linkmerce.core.naver.main.search.extract import CafeArticle
        _configs = configs("naver.main.cafe_article")
        CafeArticle(
            parser = dump_extract(CafeArticle, format="json"),
        ).extract(
            url = _configs["url"],
            domain = _configs.get("domain", "article"),
        )


###################################################################
########################## Naver Open API #########################
###################################################################

@pytest.mark.naver_open_api
class TestNaverOpenApi:
    """네이버 오픈 API 검색 결과 추출 테스트.
    - naver.openapi.search.BlogSearch
    - naver.openapi.search.NewsSearch
    - naver.openapi.search.BookSearch
    - naver.openapi.search.CafeSearch
    - naver.openapi.search.KiNSearch
    - naver.openapi.search.ImageSearch
    - naver.openapi.search.ShopSearch
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("naver.openapi.0")
        return {
            "client_id": _credentials["client_id"],
            "client_secret": _credentials["client_secret"],
        }

    def test_blog_search(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 블로그 검색 API 요청을 처리하는 테스트."""
        from linkmerce.core.naver.openapi.search.extract import BlogSearch
        _configs = configs("naver.openapi.blog_search")
        BlogSearch(
            configs = self.credentials(credentials),
            parser = dump_extract(BlogSearch, format="json", map_index="$query"),
        ).extract(
            query = _configs["query"],
            start = _configs.get("start", 1),
            display = _configs.get("display", 100),
            sort = _configs.get("sort", "sim"),
        )

    def test_news_search(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 블로그 뉴스 API 요청을 처리하는 테스트."""
        from linkmerce.core.naver.openapi.search.extract import NewsSearch
        _configs = configs("naver.openapi.news_search")
        NewsSearch(
            configs = self.credentials(credentials),
            parser = dump_extract(NewsSearch, format="json", map_index="$query"),
        ).extract(
            query = _configs["query"],
            start = _configs.get("start", 1),
            display = _configs.get("display", 100),
            sort = _configs.get("sort", "sim"),
        )

    def test_book_search(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 블로그 책 API 요청을 처리하는 테스트."""
        from linkmerce.core.naver.openapi.search.extract import BookSearch
        _configs = configs("naver.openapi.book_search")
        BookSearch(
            configs = self.credentials(credentials),
            parser = dump_extract(BookSearch, format="json", map_index="$query"),
        ).extract(
            query = _configs["query"],
            start = _configs.get("start", 1),
            display = _configs.get("display", 100),
            sort = _configs.get("sort", "sim"),
        )

    def test_cafe_search(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 카페글 API 요청을 처리하는 테스트."""
        from linkmerce.core.naver.openapi.search.extract import CafeSearch
        _configs = configs("naver.openapi.cafe_search")
        CafeSearch(
            configs = self.credentials(credentials),
            parser = dump_extract(CafeSearch, format="json", map_index="$query"),
        ).extract(
            query = _configs["query"],
            start = _configs.get("start", 1),
            display = _configs.get("display", 100),
            sort = _configs.get("sort", "sim"),
        )

    def test_kin_search(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 지식iN API 요청을 처리하는 테스트."""
        from linkmerce.core.naver.openapi.search.extract import KiNSearch
        _configs = configs("naver.openapi.kin_search")
        KiNSearch(
            configs = self.credentials(credentials),
            parser = dump_extract(KiNSearch, format="json", map_index="$query"),
        ).extract(
            query = _configs["query"],
            start = _configs.get("start", 1),
            display = _configs.get("display", 100),
            sort = _configs.get("sort", "sim"),
        )

    def test_image_search(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 이미지 API 요청을 처리하는 테스트."""
        from linkmerce.core.naver.openapi.search.extract import ImageSearch
        _configs = configs("naver.openapi.image_search")
        ImageSearch(
            configs = self.credentials(credentials),
            parser = dump_extract(ImageSearch, format="json", map_index="$query"),
        ).extract(
            query = _configs["query"],
            start = _configs.get("start", 1),
            display = _configs.get("display", 100),
            sort = _configs.get("sort", "sim"),
            filter = _configs.get("filter", "all"),
        )

    def test_shopping_search(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 쇼핑 API 요청을 처리하는 테스트."""
        from linkmerce.core.naver.openapi.search.extract import ShopSearch
        _configs = configs("naver.openapi.shopping_search")
        ShopSearch(
            configs = self.credentials(credentials),
            parser = dump_extract(ShopSearch, format="json", map_index="$query"),
        ).extract(
            query = _configs["query"],
            start = _configs.get("start", 1),
            display = _configs.get("display", 100),
            sort = _configs.get("sort", "sim"),
        )


###################################################################
########################## Sabangnet ##############################
###################################################################

@pytest.mark.sabangnet
class TestSabangnet:
    """사방넷 데이터 추출 테스트.
    - sabangnet.admin.account.Account
    - sabangnet.admin.account.ShopNormal
    - sabangnet.admin.account.AccountNormal
    - sabangnet.admin.order.Order
    - sabangnet.admin.order.OrderDownload
    - sabangnet.admin.order.OrderStatus
    - sabangnet.admin.order.ProductMapping
    - sabangnet.admin.order.SkuMapping
    - sabangnet.admin.product.Product
    - sabangnet.admin.product.Option
    - sabangnet.admin.product.OptionDownload
    - sabangnet.admin.product.AddProductGroup
    - sabangnet.admin.product.AddProduct
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("sabangnet.admin")
        return {
            "userid": _credentials["userid"],
            "passwd": _credentials["passwd"],
            "domain": _credentials["domain"],
        }

    def test_account(self, credentials: YamlReader, dump_extract: Callable):
        """사방넷 쇼핑몰로그인 메뉴의 쇼핑몰 계정 목록을 검색 유형 단위로 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.account.extract import Account
        for region_type in ["auto", "global"]:
            Account(
                configs = self.credentials(credentials),
                parser = dump_extract(Account, format="json", map_index=region_type),
            ).extract(region_type=region_type)

    def test_shop_normal(self, credentials: YamlReader, dump_extract: Callable):
        """사방넷 쇼핑몰관리(일반) 메뉴의 일반 쇼핑몰 목록을 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.account.extract import ShopNormal
        ShopNormal(
            configs = self.credentials(credentials),
            parser = dump_extract(ShopNormal, format="json"),
        ).extract()

    def test_account_normal(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """사방넷 쇼핑몰 정보 보기 팝업의 일반 쇼핑몰 정보를 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.account.extract import AccountNormal
        _configs = configs("sabangnet.admin.account_normal")
        AccountNormal(
            configs = self.credentials(credentials),
            parser = dump_extract(AccountNormal, format="json"),
        ).extract(
            shop_id = _configs["shop_id"],
        )

    def test_order(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """사방넷 주문서확인처리 메뉴의 주문 내역을 페이지 단위로 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.extract import Order
        _configs = options("sabangnet.admin.order")
        Order(
            configs = self.credentials(credentials),
            parser = dump_extract(Order, format="json"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "reg_dm"),
            order_status_div = _configs.get("order_status_div", str()),
            order_status = _configs.get("order_status", list()),
            shop_id = _configs.get("shop_id", str()),
            sort_type = _configs.get("sort_type", "ord_no_asc"),
        )

    def test_order_download(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """사방넷 주문서확인처리 메뉴의 주문 내역을 엑셀로 다운로드하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.extract import OrderDownload
        _configs = configs("sabangnet.admin.order_download")
        for name, no in _configs["download_no"].items():
            OrderDownload(
                configs = self.credentials(credentials),
                parser = dump_extract(OrderDownload, format="xlsx", map_index=name),
            ).extract(
                download_no = no,
                start_date = _configs.get("start_date", yesterday),
                end_date = _configs.get("end_date", ":start_date:"),
                date_type = _configs.get("date_type", "reg_dm"),
                order_seq = _configs.get("order_seq", list()),
                order_status_div = _configs.get("order_status_div", str()),
                order_status = _configs.get("order_status", list()),
                shop_id = _configs.get("shop_id", str()),
                sort_type = _configs.get("sort_type", "ord_no_asc"),
            )

    @pytest.mark.skip
    def test_order_status(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """사방넷 주문서확인처리 메뉴의 주문 내역을 일자 유형별로 엑셀 다운로드하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.extract import OrderStatus
        _configs = configs("sabangnet.admin.order_status")
        OrderStatus(
            configs = self.credentials(credentials),
            parser = dump_extract(OrderStatus, format="xlsx", map_index="$date_type"),
        ).extract(
            download_no = _configs["download_no"],
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", ["delivery_confirm_date", "cancel_dt", "rtn_dt", "chng_dt"]),
            order_seq = _configs.get("order_seq", list()),
            order_status_div = _configs.get("order_status_div", str()),
            order_status = _configs.get("order_status", list()),
            shop_id = _configs.get("shop_id", str()),
            sort_type = _configs.get("sort_type", "ord_no_asc"),
        )

    def test_product_mapping(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """사방넷 품번코드매핑관리 메뉴의 매핑 내역을 페이지 단위로 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.extract import ProductMapping
        _configs = options("sabangnet.admin.product_mapping")
        ProductMapping(
            configs = self.credentials(credentials),
            parser = dump_extract(ProductMapping, format="json"),
        ).extract(
            start_date = _configs.get("start_date", ":base_date:"),
            end_date = _configs.get("end_date", ":today:"),
            shop_id = _configs.get("shop_id", str()),
        )

    def test_sku_mapping(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """사방넷 단품코드매핑관리 메뉴의 매핑문자열 보기 팝업에서 매핑문자열을 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.extract import SkuMapping
        _configs = configs("sabangnet.admin.sku_mapping")
        SkuMapping(
            configs = self.credentials(credentials),
            parser = dump_extract(SkuMapping, format="json"),
        ).extract(
            query = {
                "product_id_shop": _configs["product_id_shop"],
                "shop_id": _configs["shop_id"],
                "product_id": _configs["product_id"],
            },
        )

    def test_product(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """사방넷상품조회수정 메뉴의 상품 목록을 페이지 단위로 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.extract import Product
        _configs = options("sabangnet.admin.product")
        Product(
            configs = self.credentials(credentials),
            parser = dump_extract(Product, format="json"),
        ).extract(
            start_date = _configs.get("start_date", ":base_date:"),
            end_date = _configs.get("end_date", ":today:"),
            date_type = _configs.get("date_type", "001"),
            sort_type = _configs.get("sort_type", "001"),
            sort_asc = _configs.get("sort_asc", True),
            is_deleted = _configs.get("is_deleted", False),
            product_status = _configs.get("product_status"),
        )

    def test_option(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """사방넷상품조회수정 메뉴의 옵션관리 팝업에서 옵션 목록을 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.extract import Option
        _configs = configs("sabangnet.admin.option")
        Option(
            configs = self.credentials(credentials),
            parser = dump_extract(Option, format="json", map_index="$product_id"),
        ).extract(
            product_id = _configs["product_id"],
        )

    def test_option_download(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """사방넷단품대량수정 메뉴의 옵션 목록을 엑셀로 다운로드하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.extract import OptionDownload
        _configs = options("sabangnet.admin.option_download")
        OptionDownload(
            configs = self.credentials(credentials),
            parser = dump_extract(OptionDownload, format="xlsx"),
        ).extract(
            start_date = _configs.get("start_date", ":base_date:"),
            end_date = _configs.get("end_date", ":today:"),
            date_type = _configs.get("date_type", "prdFstRegsDt"),
            sort_type = _configs.get("sort_type", "prdNo"),
            sort_asc = _configs.get("sort_asc", True),
            is_deleted = _configs.get("is_deleted", False),
            product_status = _configs.get("product_status", list()),
        )

    def test_add_product_group(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """사방넷추가상품관리 메뉴의 추가상품 그룹 목록을 페이지 단위로 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.extract import AddProductGroup
        _configs = options("sabangnet.admin.add_product_group")
        AddProductGroup(
            configs = self.credentials(credentials),
            parser = dump_extract(AddProductGroup, format="json"),
        ).extract(
            start_date = _configs.get("start_date", ":base_date:"),
            end_date = _configs.get("end_date", ":today:"),
            shop_id = _configs.get("shop_id", str()),
        )

    def test_add_product(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """사방넷추가상품관리 메뉴의 추가상품그룹관리 팝업에서 추가상품 목록을 조회하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.extract import AddProduct
        _configs = configs("sabangnet.admin.add_product")
        AddProduct(
            configs = self.credentials(credentials),
            parser = dump_extract(AddProduct, format="json", map_index="$group_id"),
        ).extract(
            group_id = _configs["group_id"],
        )


###################################################################
######################### SearchAd API ############################
###################################################################

@pytest.mark.searchad_api
class TestSearchAdApi:
    """네이버 검색광고 API 데이터 추출 테스트.
    - searchad.api.report.Campaign
    - searchad.api.report.Adgroup
    - searchad.api.report.MasterAd
    - searchad.api.report.Media
    - searchad.api.report.AdvancedReport
    - searchad.api.contract.TimeContract
    - searchad.api.contract.BrandNewContract
    - searchad.api.keyword.Keyword
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("searchad.api.0")
        return {
            "api_key": _credentials["api_key"],
            "secret_key": _credentials["secret_key"],
            "customer_id": _credentials["customer_id"],
        }

    def test_campaign(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 검색광고 캠페인 마스터 데이터를 다운로드하는 테스트."""
        from linkmerce.core.searchad.api.report.extract import Campaign
        _configs = options("searchad.api.campaign")
        Campaign(
            configs = self.credentials(credentials),
            parser = dump_extract(Campaign, format="tsv"),
        ).extract(
            from_date = _configs.get("from_date"),
        )

    def test_adgroup(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 검색광고 광고그룹 마스터 데이터를 다운로드하는 테스트."""
        from linkmerce.core.searchad.api.report.extract import Adgroup
        _configs = options("searchad.api.adgroup")
        Adgroup(
            configs = self.credentials(credentials),
            parser = dump_extract(Adgroup, format="tsv"),
        ).extract(
            from_date = _configs.get("from_date"),
        )

    def test_master_ad(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """모든 소재 유형의 네이버 검색광고 마스터 데이터를 일괄 다운로드하는 테스트."""
        from linkmerce.core.searchad.api.report.extract import MasterAd
        _configs = options("searchad.api.test_master_ad")
        _parser = dump_extract(MasterAd, format="tsv", map_index="$report_type")

        def custom_dump(response: dict[str, str], *args, **kwargs):
            for report_type, tsv_data in response.items():
                _parser(tsv_data if tsv_data else str(), *args, report_type=report_type, **kwargs)

        MasterAd(
            configs = self.credentials(credentials),
            parser = custom_dump,
        ).extract(
            from_date = _configs.get("from_date"),
        )

    @pytest.mark.skip
    def test_media(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 검색광고 광고매체 마스터 데이터를 다운로드하는 테스트."""
        from linkmerce.core.searchad.api.report.extract import Media
        _configs = options("searchad.api.media")
        Media(
            configs = self.credentials(credentials),
            parser = dump_extract(Media, format="tsv"),
        ).extract(
            from_date = _configs.get("from_date"),
        )

    def test_advanced_report(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """다차원 보고서의 바탕이 되는 광고성과 및 전환 보고서를 다운로드하는 테스트."""
        from linkmerce.core.searchad.api.report.extract import AdvancedReport
        _configs = options("searchad.api.report")
        _parser = dump_extract(AdvancedReport, format="tsv", map_index="$report_type")

        def custom_dump(response: dict[str, str], *args, **kwargs):
            for report_type, tsv_data in response.items():
                _parser(tsv_data if tsv_data else str(), *args, report_type=report_type, **kwargs)

        AdvancedReport(
            configs = self.credentials(credentials),
            parser = custom_dump,
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
        )

    def test_time_contract(self, credentials: YamlReader, dump_extract: Callable):
        """네이버 검색광고 API로 브랜드검색 광고 계약기간 데이터를 조회하는 테스트."""
        from linkmerce.core.searchad.api.contract.extract import TimeContract
        TimeContract(
            configs = self.credentials(credentials),
            parser = dump_extract(TimeContract, format="json"),
        ).extract()

    def test_brand_new_contract(self, credentials: YamlReader, dump_extract: Callable):
        """네이버 검색광고 API로 신제품검색 광고 계약기간 데이터를 조회하는 테스트."""
        from linkmerce.core.searchad.api.contract.extract import BrandNewContract
        BrandNewContract(
            configs = self.credentials(credentials),
            parser = dump_extract(BrandNewContract, format="json"),
        ).extract()

    def test_keyword(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """검색광고 API로 키워드 도구의 연관키워드 조회 결과를 수집하는 테스트."""
        from linkmerce.core.searchad.api.keyword.extract import Keyword
        _configs = configs("searchad.api.keyword")
        Keyword(
            configs = self.credentials(credentials),
            parser = dump_extract(Keyword, format="json"),
        ).extract(
            keywords = _configs["keywords"],
            max_rank = _configs.get("max_rank"),
            show_detail = _configs.get("show_detail", True),
        )


###################################################################
######################## SearchAd Center ##########################
###################################################################

@pytest.mark.searchad_center
class TestSearchAdCenter:
    """네이버 광고주센터 데이터 추출 테스트.
    - searchad.center.report.DailyReport
    - searchad.center.exposure.ExposureDiagnosis
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("searchad.center.0")
        return dict(
            configs = {
                "account_no": _credentials["account_no"],
                "customer_id": _credentials["customer_id"],
            },
            cookies = _credentials["cookies"],
        )

    def test_daily_report(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """네이버 광고주센터에서 고정된 항목의 다차원 보고서를 다운로드하는 테스트."""
        from linkmerce.core.searchad.center.report.extract import DailyReport
        _configs = configs("searchad.center.daily_report")
        DailyReport(
            **self.credentials(credentials),
            parser = dump_extract(DailyReport, format="csv"),
        ).extract(
            report_id = _configs["report_id"],
            report_name = _configs["report_name"],
            userid = _configs["userid"],
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
        )

    def test_exposure_diagnosis(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 광고주센터에서 광고 노출 진단 메뉴의 키워드별 노출 진단 결과를 조회하는 테스트."""
        from linkmerce.core.searchad.center.exposure.extract import ExposureDiagnosis
        _configs = configs("searchad.center.exposure_diagnosis")
        ExposureDiagnosis(
            **self.credentials(credentials),
            parser = dump_extract(ExposureDiagnosis, format="json", map_index="$keyword"),
        ).extract(
            keyword = _configs["keyword"],
            domain = _configs.get("domain", "search"),
            mobile = _configs.get("mobile", True),
            is_own = _configs.get("is_own"),
        )


###################################################################
######################### SearchAd GFA ############################
###################################################################

@pytest.mark.searchad_gfa
class TestSearchAdGfa:
    """네이버 성과형 디스플레이 광고 데이터 추출 테스트.
    - searchad.gfa.report.Campaign
    - searchad.gfa.report.AdSet
    - searchad.gfa.report.Creative
    - searchad.gfa.report.PerformanceReport
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("searchad.gfa.0")
        return dict(
            configs = {"account_no": _credentials["account_no"]},
            cookies = _credentials["cookies"],
        )

    def test_campaign(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 성과형 디스플레이 광고 캠페인 목록을 조회하는 테스트."""
        from linkmerce.core.searchad.gfa.report.extract import Campaign
        _configs = options("searchad.gfa.campaign")
        Campaign(
            **self.credentials(credentials),
            parser = dump_extract(Campaign, format="json", map_index="$status"),
        ).extract(
            status = _configs.get("status", "RUNNABLE"),
        )

    def test_ad_set(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 성과형 디스플레이 광고 그룹 목록을 조회하는 테스트."""
        from linkmerce.core.searchad.gfa.report.extract import AdSet
        _configs = options("searchad.gfa.ad_set")
        AdSet(
            **self.credentials(credentials),
            parser = dump_extract(AdSet, format="json", map_index="$status"),
        ).extract(
            status = _configs.get("status", "ALL"),
        )

    def test_asset_group(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 성과형 디스플레이 광고 애셋 그룹 목록을 조회하는 테스트."""
        from linkmerce.core.searchad.gfa.report.extract import AssetGroup
        _configs = configs("searchad.gfa.asset_group")
        AssetGroup(
            **self.credentials(credentials),
            parser = dump_extract(AssetGroup, format="json", map_index="$status"),
        ).extract(
            campaign_id = _configs["campaign_id"],
            status = _configs.get("status", "ALL"),
        )

    def test_creative(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 성과형 디스플레이 광고 소재 목록을 조회하는 테스트."""
        from linkmerce.core.searchad.gfa.report.extract import Creative
        _configs = options("searchad.gfa.creative")
        Creative(
            **self.credentials(credentials),
            parser = dump_extract(Creative, format="json", map_index="$status"),
        ).extract(
            status = _configs.get("status", "ALL"),
        )

    def test_campaign_report(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """네이버 성과형 디스플레이 광고 성과 보고서를 다운로드하는 테스트."""
        from linkmerce.core.searchad.gfa.report.extract import PerformanceReport
        _configs = options("searchad.gfa.campaign_report")
        PerformanceReport(
            **self.credentials(credentials),
            parser = dump_extract(PerformanceReport, format="zip", map_index="campaign"),
        ).extract(
            ad_unit = "CAMPAIGN",
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "DAY"),
            columns = _configs.get("columns", ":default:"),
            wait_seconds = _configs.get("wait_seconds", 60),
            wait_interval = _configs.get("wait_interval", 1),
            progress = _configs.get("progress", True),
        )

    def test_asset_group_report(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """네이버 성과형 디스플레이 광고 애셋 그룹 보고서를 다운로드하는 테스트."""
        from linkmerce.core.searchad.gfa.report.extract import PerformanceReport
        _configs = options("searchad.gfa.asset_group_report")
        PerformanceReport(
            **self.credentials(credentials),
            parser = dump_extract(PerformanceReport, format="zip", map_index="asset_group"),
        ).extract(
            ad_unit = "ASSET_GROUP",
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "DAY"),
            columns = _configs.get("columns", ":default:"),
            wait_seconds = _configs.get("wait_seconds", 60),
            wait_interval = _configs.get("wait_interval", 1),
            progress = _configs.get("progress", True),
        )

    def test_creative_report(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """네이버 성과형 디스플레이 광고 성과 보고서를 다운로드하는 테스트."""
        from linkmerce.core.searchad.gfa.report.extract import PerformanceReport
        _configs = options("searchad.gfa.creative_report")
        PerformanceReport(
            **self.credentials(credentials),
            parser = dump_extract(PerformanceReport, format="zip", map_index="creative"),
        ).extract(
            ad_unit = "CREATIVE",
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "DAY"),
            columns = _configs.get("columns", ":default:"),
            wait_seconds = _configs.get("wait_seconds", 60),
            wait_interval = _configs.get("wait_interval", 1),
            progress = _configs.get("progress", True),
        )


###################################################################
######################## SmartStore API ###########################
###################################################################

@pytest.mark.smartstore_api
class TestSmartstoreApi:
    """스마트스토어 커머스 API 데이터 추출 테스트.
    - smartstore.api.product.Product
    - smartstore.api.product.Option
    - smartstore.api.product.Category
    - smartstore.api.order.Order
    - smartstore.api.order.OrderStatus
    - smartstore.api.settlement.Settlement
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("smartstore.api.0")
        return {
            "client_id": _credentials["client_id"],
            "client_secret": _credentials["client_secret"],
        }

    def test_product(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 커머스 API로 상품 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.smartstore.api.product.extract import Product
        _configs = options("smartstore.api.product")
        Product(
            configs = self.credentials(credentials),
            parser = dump_extract(Product, format="json"),
        ).extract(
            search_keyword = _configs.get("search_keyword", list()),
            keyword_type = _configs.get("keyword_type", "CHANNEL_PRODUCT_NO"),
            status_type = _configs.get("status_type", ["SALE"]),
            period_type = _configs.get("period_type", "PROD_REG_DAY"),
            from_date = _configs.get("from_date"),
            to_date = _configs.get("to_date"),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_option(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 커머스 API로 채널 상품 조회 결과를 수집하는 테스트."""
        from linkmerce.core.smartstore.api.product.extract import Option
        _configs = configs("smartstore.api.option")
        Option(
            configs = self.credentials(credentials),
            parser = dump_extract(Option, format="json", map_index="$product_id"),
        ).extract(
            product_id = _configs["product_id"],
            max_retries = _configs.get("max_retries", 5),
        )

    def test_category(self, credentials: YamlReader, dump_extract: Callable):
        """네이버 커머스 API로 전체 카테고리 조회 결과를 수집하는 테스트."""
        from linkmerce.core.smartstore.api.product.extract import Category
        Category(
            configs = self.credentials(credentials),
            parser = dump_extract(Category, format="json"),
        ).extract()

    def test_order(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """네이버 커머스 API로 상품 주문 내역 조회 결과를 수집하는 테스트."""
        from linkmerce.core.smartstore.api.order.extract import Order
        _configs = options("smartstore.api.order")
        Order(
            configs = self.credentials(credentials),
            parser = dump_extract(Order, format="json"),
        ).extract(
            start_datetime = _configs.get("start_datetime", f"{yesterday}T00:00:00.000+09:00"),
            end_datetime = _configs.get("end_datetime", f"{yesterday}T23:59:59.999+09:00"),
            range_type = _configs.get("range_type", "PAYED_DATETIME"),
            product_order_status = _configs.get("product_order_status", list()),
            claim_status = _configs.get("claim_status", list()),
            place_order_status = _configs.get("place_order_status", list()),
            page_start = _configs.get("page_start", 1),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_order_status(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """네이버 커머스 API로 변경 상품 주문 내역 조회 결과를 수집하는 테스트."""
        from linkmerce.core.smartstore.api.order.extract import OrderStatus
        _configs = options("smartstore.api.order_status")
        OrderStatus(
            configs = self.credentials(credentials),
            parser = dump_extract(OrderStatus, format="json"),
        ).extract(
            start_datetime = _configs.get("start_datetime", f"{yesterday}T00:00:00.000+09:00"),
            end_datetime = _configs.get("end_datetime", f"{yesterday}T23:59:59.999+09:00"),
            last_changed_type = _configs.get("last_changed_type"),
            max_retries = _configs.get("max_retries", 5),
        )

    def test_settlement(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, days_ago: Callable):
        """네이버 커머스 API로 건별 정산 내역 조회 결과를 수집하는 테스트."""
        from linkmerce.core.smartstore.api.settlement.extract import Settlement
        _configs = options("smartstore.api.settlement")
        Settlement(
            configs = self.credentials(credentials),
            parser = dump_extract(Settlement, format="json"),
        ).extract(
            start_date = _configs.get("start_date", days_ago(14)),
            end_date = _configs.get("end_date", ":start_date:"),
            period_type = _configs.get("period_type", "SETTLE_COMPLETE_DATE"),
            settle_type = _configs.get("settle_type"),
            settle_decision_type = _configs.get("settle_decision_type"),
            max_retries = _configs.get("max_retries", 5),
        )


###################################################################
###################### SmartStore Bizdata API #####################
###################################################################

@pytest.mark.ss_bizdata_api
class TestSmartstoreBizdataApi:
    """스마트스토어 API데이터솔루션(통계) 데이터 추출 테스트.
    - smartstore.api.bizdata.MarketingChannel
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("smartstore.bizdata.0")
        return {
            "client_id": _credentials["client_id"],
            "client_secret": _credentials["client_secret"],
        }

    def channel_seq(self, reader: YamlReader) -> int | str:
        return reader("smartstore.bizdata.0")["channel_seq"]

    def test_marketing_channel(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """네이버 커머스 API로 사용자 정의 채널 상세 데이터를 조회하는 테스트."""
        from linkmerce.core.smartstore.api.bizdata.extract import MarketingChannel
        _configs = options("smartstore.bizdata.marketing_channel")
        MarketingChannel(
            configs = self.credentials(credentials),
            parser = dump_extract(MarketingChannel, format="json"),
        ).extract(
            channel_seq = self.channel_seq(credentials),
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            max_retries = _configs.get("max_retries", 5),
        )


###################################################################
##################### Shopping Partner Center #####################
###################################################################

@pytest.mark.ss_hcenter
class TestShoppingPartnerCenter:
    """네이버 쇼핑파트너센터 데이터 추출 테스트.
    - smartstore.hcenter.catalog.BrandCatalog
    - smartstore.hcenter.catalog.BrandProduct
    - smartstore.hcenter.pageview.PageViewByDevice
    - smartstore.hcenter.pageview.PageViewByUrl
    - smartstore.hcenter.sales.StoreSales
    - smartstore.hcenter.sales.CategorySales
    - smartstore.hcenter.sales.ProductSales
    """

    eol_date = dt.date(2026, 2, 26)

    def cookies(self, reader: YamlReader) -> str:
        return reader("smartstore.hcenter")["cookies"]

    def test_brand_catalog(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 브랜드 카탈로그 목록을 조회하는 테스트."""
        from linkmerce.core.smartstore.hcenter.catalog.extract import BrandCatalog
        _configs = configs("smartstore.hcenter.brand_catalog")
        BrandCatalog(
            cookies = self.cookies(credentials),
            parser = dump_extract(BrandCatalog, format="json", map_index="$brand_ids"),
        ).extract(
            brand_ids = _configs["brand_ids"],
            sort_type = _configs.get("sort_type", "recent"),
            is_brand_catalog = _configs.get("is_brand_catalog"),
            page = _configs.get("page", 0),
            page_size = _configs.get("page_size", 10),
        )

    def test_brand_product(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 브랜드 상품 목록을 조회하는 테스트."""
        from linkmerce.core.smartstore.hcenter.catalog.extract import BrandProduct
        _configs = configs("smartstore.hcenter.brand_product")
        BrandProduct(
            cookies = self.cookies(credentials),
            parser = dump_extract(BrandProduct, format="json", map_index="$brand_ids"),
        ).extract(
            brand_ids = _configs["brand_ids"],
            mall_seq = _configs.get("mall_seq"),
            sort_type = _configs.get("sort_type", "recent"),
            is_brand_store = _configs.get("is_brand_store"),
            page = _configs.get("page", 0),
            page_size = _configs.get("page_size", 10),
        )

    def test_page_view_by_device(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 브랜드 스토어의 일별/기기별 방문 통계 데이터를 조회하는 테스트."""
        from linkmerce.core.smartstore.hcenter.pageview.extract import PageViewByDevice
        _configs = configs("smartstore.hcenter.page_view_by_device")
        PageViewByDevice(
            cookies = self.cookies(credentials),
            parser = dump_extract(PageViewByDevice, format="json", map_index="$mall_seq"),
        ).extract(
            mall_seq = _configs["mall_seq"],
            start_date = _configs.get("start_date", self.eol_date),
            end_date = _configs.get("end_date", ":start_date:"),
        )

    def test_page_view_by_url(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 브랜드 스토어의 일별/URL별 방문 통계 데이터를 조회하는 테스트."""
        from linkmerce.core.smartstore.hcenter.pageview.extract import PageViewByUrl
        _configs = configs("smartstore.hcenter.page_view_by_url")
        PageViewByUrl(
            cookies = self.cookies(credentials),
            parser = dump_extract(PageViewByUrl, format="json", map_index="$mall_seq"),
        ).extract(
            mall_seq = _configs["mall_seq"],
            start_date = _configs.get("start_date", self.eol_date),
            end_date = _configs.get("end_date", ":start_date:"),
        )

    def test_store_sales(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 스토어의 매출 데이터를 조회하는 공통 테스트."""
        from linkmerce.core.smartstore.hcenter.sales.extract import StoreSales
        _configs = configs("smartstore.hcenter.store_sales")
        StoreSales(
            cookies = self.cookies(credentials),
            parser = dump_extract(StoreSales, format="json", map_index="$mall_seq"),
        ).extract(
            mall_seq = _configs["mall_seq"],
            start_date = _configs.get("start_date", self.eol_date),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "daily"),
            page = _configs.get("page", 1),
            page_size = _configs.get("page_size", 1000),
        )

    def test_category_sales(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 스토어의 카테고리별 매출 데이터를 조회하는 공통 테스트."""
        from linkmerce.core.smartstore.hcenter.sales.extract import CategorySales
        _configs = configs("smartstore.hcenter.category_sales")
        CategorySales(
            cookies = self.cookies(credentials),
            parser = dump_extract(CategorySales, format="json", map_index="$mall_seq"),
        ).extract(
            mall_seq = _configs["mall_seq"],
            start_date = _configs.get("start_date", self.eol_date),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "daily"),
            page = _configs.get("page", 1),
            page_size = _configs.get("page_size", 1000),
        )

    def test_product_sales(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """네이버 스토어의 상품별 매출 데이터를 조회하는 공통 테스트."""
        from linkmerce.core.smartstore.hcenter.sales.extract import ProductSales
        _configs = configs("smartstore.hcenter.product_sales")
        ProductSales(
            cookies = self.cookies(credentials),
            parser = dump_extract(ProductSales, format="json", map_index="$mall_seq"),
        ).extract(
            mall_seq = _configs["mall_seq"],
            start_date = _configs.get("start_date", self.eol_date),
            end_date = _configs.get("end_date", ":start_date:"),
            date_type = _configs.get("date_type", "daily"),
            page = _configs.get("page", 1),
            page_size = _configs.get("page_size", 1000),
        )


###################################################################
############################ Tiktok Ads ###########################
###################################################################

@pytest.mark.tiktok_ads
class TestTiktokAds:
    """틱톡 광고 API 데이터 추출 테스트.
    - tiktok.api.ads.Campaign
    - tiktok.api.ads.AdGroup
    - tiktok.api.ads.Ad
    - tiktok.api.ads.SyncReport
    - tiktok.api.ads.AsyncReport
    """

    def credentials(self, reader: YamlReader) -> dict:
        _credentials = reader("tiktok.business_api.0")
        return {"access_token": _credentials["access_token"]}

    def test_campaign(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """틱톡 캠페인 목록을 조회하는 테스트."""
        from linkmerce.core.tiktok.api.ads.management.extract import Campaign
        _configs = configs("tiktok.api.campaign")
        Campaign(
            configs = self.credentials(credentials),
            parser = dump_extract(Campaign, format="json"),
        ).extract(
            advertiser_id = _configs["advertiser_id"],
            fields = _configs.get("fields", None),
            primary_status = _configs.get("primary_status", None),
        )

    def test_adgroup(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """틱톡 광고그룹 목록을 조회하는 테스트."""
        from linkmerce.core.tiktok.api.ads.management.extract import Adgroup
        _configs = configs("tiktok.api.adgroup")
        Adgroup(
            configs = self.credentials(credentials),
            parser = dump_extract(Adgroup, format="json"),
        ).extract(
            advertiser_id = _configs["advertiser_id"],
            fields = _configs.get("fields", None),
            primary_status = _configs.get("primary_status", None),
        )

    def test_ad(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """틱톡 광고 목록을 조회하는 테스트."""
        from linkmerce.core.tiktok.api.ads.management.extract import Ad
        _configs = configs("tiktok.api.ad")
        Ad(
            configs = self.credentials(credentials),
            parser = dump_extract(Ad, format="json"),
        ).extract(
            advertiser_id = _configs["advertiser_id"],
            fields = _configs.get("fields", None),
            primary_status = _configs.get("primary_status", None),
        )

    def test_sync_report(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """틱톡 실시간 광고 성과를 조회하는 테스트."""
        from linkmerce.core.tiktok.api.ads.report.extract import SyncReport
        _configs = configs("tiktok.api.sync_report")
        SyncReport(
            configs = self.credentials(credentials),
            parser = dump_extract(SyncReport, format="json"),
        ).extract(
            advertiser_id = _configs["advertiser_id"],
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            dimensions = _configs.get("dimensions", None),
            metrics = _configs.get("metrics", None),
        )

    def test_async_report(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """틱톡 대용량 광고 보고서를 조회하는 테스트."""
        from linkmerce.core.tiktok.api.ads.report.extract import AsyncReport
        _configs = configs("tiktok.api.async_report")
        AsyncReport(
            configs = self.credentials(credentials),
            parser = dump_extract(AsyncReport, format="csv"),
        ).extract(
            advertiser_id = _configs["advertiser_id"],
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", ":start_date:"),
            dimensions = _configs.get("dimensions", None),
            metrics = _configs.get("metrics", None),
            wait_seconds = _configs.get("wait_seconds", 60),
            wait_interval = _configs.get("wait_interval", 1),
        )


###################################################################
######################## Toss Shopping API ########################
###################################################################

@pytest.mark.toss_api
class TestTossApi:
    """토스쇼핑 API 데이터 추출 테스트.
    - toss.api.product.Product
    - toss.api.product.Item
    - toss.api.order.Order
    - toss.api.settlement.Settlement
    """

    def credentials(self, reader: YamlReader) -> dict:
        return reader("toss.shopping_api.0")

    def test_product(self, credentials: YamlReader, dump_extract: Callable):
        """토스쇼핑 API로 상품 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.toss.api.product.extract import Product
        Product(
            configs = self.credentials(credentials),
            parser = dump_extract(Product, format="json"),
        ).extract()

    def test_product_detail(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """토스쇼핑 API로 상품 상세 정보 조회 결과를 수집하는 테스트."""
        from linkmerce.core.toss.api.product.extract import ProductDetail
        _configs = configs("toss.api.product_detail")
        ProductDetail(
            configs = self.credentials(credentials),
            parser = dump_extract(ProductDetail, format="json", map_index=_configs["product_id"]),
        ).extract(
            product_id = [_configs["product_id"]],
        )

    def test_item(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """토스쇼핑 API로 상품 옵션 목록 조회 결과를 수집하는 테스트."""
        from linkmerce.core.toss.api.product.extract import Item
        _configs = configs("toss.api.item")
        Item(
            configs = self.credentials(credentials),
            parser = dump_extract(Item, format="json", map_index=_configs["product_id"]),
        ).extract(
            product_ids = [_configs["product_id"]],
        )

    def test_order(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """토스쇼핑 API로 주문 내역 조회 결과를 수집하는 테스트."""
        from linkmerce.core.toss.api.order.extract import Order
        _configs = options("toss.api.order")
        Order(
            configs = self.credentials(credentials),
            parser = dump_extract(Order, format="json"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", yesterday),
            status = _configs.get("status", None),
        )

    def test_settlement(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """토스쇼핑 API로 정산 내역 조회 결과를 수집하는 테스트."""
        from linkmerce.core.toss.api.settlement.extract import Settlement
        _configs = options("toss.api.settlement")
        Settlement(
            configs = self.credentials(credentials),
            parser = dump_extract(Settlement, format="json"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", yesterday),
            date_type = _configs.get("date_type", "PAYOUT_DATE"),
        )


###################################################################
########################## Toss Shopping ##########################
###################################################################

@pytest.mark.toss_shopping
class TestTossShopping:
    """토스쇼핑 데이터 추출 테스트.
    - toss.shopping.ads.Campaign
    - toss.shopping.ads.AdSet
    - toss.shopping.ads.Ad
    - toss.shopping.ads.PerformanceReport
    - toss.shopping.order.Order
    """

    def credentials(self, reader: YamlReader) -> dict:
        info = reader("toss.shopping.0")
        return {
            "cookies": info["cookies"],
            "configs": {
                "merchant_id": info["merchant_id"],
                "merchant_uid": info["merchant_uid"],
            }
        }

    def test_campaign(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """토스쇼핑 광고 캠페인 목록을 조회하는 테스트."""
        from linkmerce.core.toss.shopping.ads.extract import Campaign
        _configs = options("toss.shopping.campaign")
        Campaign(
            **self.credentials(credentials),
            parser = dump_extract(Campaign, format="json"),
        ).extract(
            start_date = _configs.get("start_date", ":last_7_days:"),
            end_date = _configs.get("end_date", ":last_7_days:"),
            is_deleted = _configs.get("is_deleted", False),
        )

    def test_ad_set(self, configs: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """토스쇼핑 광고세트 목록을 조회하는 테스트."""
        from linkmerce.core.toss.shopping.ads.extract import AdSet
        _configs = configs("toss.shopping.ad_set")
        AdSet(
            **self.credentials(credentials),
            parser = dump_extract(AdSet, format="json", map_index=_configs["campaign_id"]),
        ).extract(
            campaign_id = _configs["campaign_id"],
            start_date = _configs.get("start_date", ":last_7_days:"),
            end_date = _configs.get("end_date", ":last_7_days:"),
            is_deleted = _configs.get("is_deleted", False),
        )

    def test_ad(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable):
        """토스쇼핑 광고 목록을 조회하는 테스트."""
        from linkmerce.core.toss.shopping.ads.extract import Ad
        _configs = options("toss.shopping.ad")
        index = "{},{}".format(_configs["ad_target"]["campaign_id"], _configs["ad_target"]["ad_set_id"])
        Ad(
            **self.credentials(credentials),
            parser = dump_extract(Ad, format="json", map_index=index),
        ).extract(
            ad_target = _configs["ad_target"],
            start_date = _configs.get("start_date", ":last_7_days:"),
            end_date = _configs.get("end_date", ":last_7_days:"),
            is_deleted = _configs.get("is_deleted", False),
        )

    def test_performance_report(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """토스쇼핑 광고 성과 보고서를 생성 및 다운로드하는 테스트."""
        from linkmerce.core.toss.shopping.ads.extract import PerformanceReport
        _configs = options("toss.shopping.performance_report")
        PerformanceReport(
            **self.credentials(credentials),
            parser = dump_extract(PerformanceReport, format="xlsx"),
        ).extract(
            report_name = _configs.get("report_name", "새 성과 보고서"),
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", yesterday),
            dimensions = _configs.get("dimensions", None),
            metrics = _configs.get("metrics", None),
            report_options = _configs.get("report_options", None),
        )

    def test_order(self, options: YamlReader, credentials: YamlReader, dump_extract: Callable, yesterday: dt.date):
        """토스쇼핑 주문 내역을 조회하는 테스트."""
        from linkmerce.core.toss.shopping.order.extract import Order
        _configs = options("toss.shopping.order")
        Order(
            **self.credentials(credentials),
            parser = dump_extract(Order, format="json"),
        ).extract(
            start_date = _configs.get("start_date", yesterday),
            end_date = _configs.get("end_date", yesterday),
        )
