"""데이터 변환(Transform) 테스트: `DuckDBTransformer` 동작 검증
- 실행: `pytest src/tests/test_transform.py -m transform -v -s`
    - 특정 도메인의 테스트만 실행 시 마크를 추가한다: `-m "transform and domain"`
- 결과: `src/tests/results/` 하위의 모듈 경로와 대응되는 위치에 `parse` 및 `bulk_insert` 실행 결과를 저장한다.
"""
from __future__ import annotations

from tests.conftest import TransformerHarness
import pytest

from typing import TYPE_CHECKING
import datetime as dt

if TYPE_CHECKING:
    from typing import Callable
    from linkmerce.common.transform import DuckDBTransformer
    from linkmerce.utils.nested import KeyPath
    YamlReader = Callable[[KeyPath], dict]
    Harness = Callable[[type[DuckDBTransformer]], TransformerHarness]

pytestmark = pytest.mark.transform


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
    - cafe24.api.order.OrderTime
    - cafe24.api.order.OrderDetail
    - cafe24.api.order.OrderChange
    """

    def mall_id(self, reader: YamlReader) -> str:
        return reader("cafe24.api.0")["mall_id"]

    def test_product(self, transformer_harness: Harness, credentials: YamlReader):
        """카페24 상품 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.cafe24.api.product.transform import Product
        transformer_harness(Product).transform(
            mall_id = self.mall_id(credentials),
        )

    def test_product_variant(self, transformer_harness: Harness, configs: YamlReader, credentials: YamlReader):
        """카페24 상품 품목 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.cafe24.api.product.transform import Variant
        transformer_harness(Variant).transform(
            mall_id = self.mall_id(credentials),
            product_no = configs("cafe24.api.product_variant")["product_no"],
        )

    def test_category(self, transformer_harness: Harness, credentials: YamlReader):
        """카페24 상품분류 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.cafe24.api.product.transform import Category
        transformer_harness(Category).transform(
            mall_id = self.mall_id(credentials),
        )

    def test_order(self, transformer_harness: Harness, credentials: YamlReader):
        """카페24 주문 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.cafe24.api.order.transform import Order
        transformer_harness(Order).transform(
            mall_id = self.mall_id(credentials),
        )

    def test_order_time(self, transformer_harness: Harness, credentials: YamlReader):
        """카페24 주문 품목별 상태 변경 일시를 변환하는 테스트."""
        from linkmerce.core.cafe24.api.order.transform import OrderTime
        transformer_harness(OrderTime).transform(
            mall_id = self.mall_id(credentials),
        )

    def test_order_detail(self, transformer_harness: Harness, credentials: YamlReader):
        """카페24 주문 상세 조회 결과를 변환하는 테스트."""
        from linkmerce.core.cafe24.api.order.transform import OrderDetail
        transformer_harness(OrderDetail).transform(
            mall_id = self.mall_id(credentials),
        )

    def test_order_change(self, transformer_harness: Harness, credentials: YamlReader, options: YamlReader, yesterday: dt.date):
        """카페24 품목별 상태 변경 주문 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.cafe24.api.order.transform import OrderChange
        from linkmerce.utils.date import strptime as _strptime
        _configs = options("cafe24.api.order_change")
        strptime = lambda datetime: _strptime(datetime, "%Y-%m-%dT%H:%M:%S%z", astimezone="Asia/Seoul")
        transformer_harness(OrderChange).transform(
            mall_id = self.mall_id(credentials),
            start_datetime = strptime(_configs.get("start_datetime", f"{yesterday}T00:00:00+09:00")),
            end_datetime = strptime(_configs.get("end_datetime", f"{yesterday}T23:59:59+09:00")),
        )


###################################################################
################################ CJ ###############################
###################################################################

@pytest.mark.cj_logistics
class TestCjLogistics:
    """CJ대한통운 eFLEXs 데이터 변환 테스트.
    - cj.eflexs.invoice.Invoice
    - cj.eflexs.invoice.InvoiceOrder
    - cj.eflexs.stock.Stock
    """

    def test_invoice(self, transformer_harness: Harness):
        """CJ대한통운 eFLEXs 고객매출확인 메뉴의 운송장 상세 내역을 변환하는 테스트."""
        from linkmerce.core.cj.eflexs.invoice.transform import Invoice
        transformer_harness(Invoice).transform()

    def test_invoice_order(self, transformer_harness: Harness):
        """CJ대한통운 eFLEXs 운송장 상세 내역에서 주문별 정산 내역을 변환하는 테스트."""
        from linkmerce.core.cj.eflexs.invoice.transform import InvoiceOrder
        transformer_harness(InvoiceOrder).transform()

    def test_stock(self, transformer_harness: Harness):
        """CJ대한통운 eFLEXs 상세재고조회 메뉴의 재고 내역을 변환하는 테스트."""
        from linkmerce.core.cj.eflexs.stock.transform import Stock
        transformer_harness(Stock).transform()


###################################################################
########################### Coupang Ads ###########################
###################################################################

@pytest.mark.coupang_ads
class TestCoupangAds:
    """쿠팡 광고센터 데이터 변환 테스트.
    - coupang.advertising.management.Campaign
    - coupang.advertising.management.Creative
    - coupang.advertising.report.ProductAdReport
    - coupang.advertising.report.NewCustomerAdReport
    """

    def vendor_id(self, reader: YamlReader) -> str:
        return reader("coupang.advertising.0")["vendor_id"]

    def test_campaign(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 광고센터 캠페인 목록을 변환하는 테스트."""
        from linkmerce.core.coupang.advertising.management.transform import Campaign
        transformer_harness(Campaign).transform(
            vendor_id = self.vendor_id(credentials),
        )

    @pytest.mark.skip
    def test_creative(self, transformer_harness: Harness, configs: YamlReader, credentials: YamlReader):
        """쿠팡 광고센터 신규 구매 고객 확보(NCA) 캠페인의 소재 정보를 변환하는 테스트."""
        from linkmerce.core.coupang.advertising.management.transform import Creative
        transformer_harness(Creative).transform(
            vendor_id = self.vendor_id(credentials),
            map_index = configs("coupang.advertising.creative")["campaign_ids"],
        )

    def test_product_adreport(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 광고센터 매출 성장 광고 보고서를 변환하는 테스트."""
        from linkmerce.core.coupang.advertising.report.transform import ProductAdReport
        transformer_harness(ProductAdReport).transform(
            vendor_id = self.vendor_id(credentials),
        )

    @pytest.mark.skip
    def test_new_customer_adreport(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 광고센터 신규 구매 고객 확보 광고 보고서를 변환하는 테스트."""
        from linkmerce.core.coupang.advertising.report.transform import NewCustomerAdReport
        transformer_harness(NewCustomerAdReport).transform(
            vendor_id = self.vendor_id(credentials),
        )


###################################################################
########################### Coupang Api ###########################
###################################################################

@pytest.mark.coupang_api
class TestCoupangApi:
    """쿠팡 Open API 데이터 변환 테스트.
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

    def test_product(self, transformer_harness: Harness):
        """쿠팡 상품 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.product.transform import Product
        transformer_harness(Product).transform()

    def test_product_item(self, transformer_harness: Harness):
        """쿠팡 상품 옵션 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.product.transform import ProductItem
        transformer_harness(ProductItem).transform()

    def test_product_detail(self, transformer_harness: Harness):
        """쿠팡 상품 상세 정보를 변환하는 테스트."""
        from linkmerce.core.coupang.api.product.transform import ProductDetail
        transformer_harness(ProductDetail).transform()

    def test_inventory(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 옵션의 수량, 가격, 판매상태를 변환하는 테스트."""
        from linkmerce.core.coupang.api.product.transform import Inventory
        transformer_harness(Inventory).transform(
            vendor_id = credentials("coupang.api.0")["vendor_id"],
        )

    def test_category(self, transformer_harness: Harness):
        """쿠팡 전체 카테고리 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.product.transform import Category
        transformer_harness(Category).transform()

    def test_order(self, transformer_harness: Harness):
        """쿠팡 마켓플레이스 발주서 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.order.transform import Order
        transformer_harness(Order).transform()

    def test_order_detail(self, transformer_harness: Harness):
        """쿠팡 마켓플레이스 발주서 단건 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.order.transform import OrderDetail
        transformer_harness(OrderDetail).transform()

    def test_return_request(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 마켓플레이스 반품 및 취소 요청 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.claim.transform import ReturnRequest
        transformer_harness(ReturnRequest).transform(
            vendor_id = credentials("coupang.api.0")["vendor_id"],
        )

    def test_return_request_detail(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 마켓플레이스 반품 요청 단건 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.claim.transform import ReturnRequestDetail
        transformer_harness(ReturnRequestDetail).transform(
            vendor_id = credentials("coupang.api.0")["vendor_id"],
        )

    def test_return_withdraw(self, transformer_harness: Harness):
        """쿠팡 마켓플레이스 반품 철회 이력 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.claim.transform import ReturnWithdraw
        transformer_harness(ReturnWithdraw).transform()

    def test_exchange_request(self, transformer_harness: Harness):
        """쿠팡 마켓플레이스 교환 요청 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.claim.transform import ExchangeRequest
        transformer_harness(ExchangeRequest).transform()

    def test_revenue_history(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 매출내역 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.settlement.transform import RevenueHistory
        transformer_harness(RevenueHistory).transform(
            vendor_id = credentials("coupang.api.0")["vendor_id"],
        )

    def test_rocket_inventory(self, transformer_harness: Harness):
        """쿠팡 로켓창고 재고 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.rocket_growth.transform import Inventory
        transformer_harness(Inventory).transform()

    def test_rocket_order(self, transformer_harness: Harness):
        """쿠팡 로켓그로스 주문 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.rocket_growth.transform import Order
        transformer_harness(Order).transform()

    def test_rocket_order_detail(self, transformer_harness: Harness):
        """쿠팡 로켓그로스 주문 단건 조회 결과를 변환하는 테스트."""
        from linkmerce.core.coupang.api.rocket_growth.transform import OrderDetail
        transformer_harness(OrderDetail).transform()

###################################################################
########################## Coupang Wing ###########################
###################################################################

@pytest.mark.coupang_wing
class TestCoupangWing:
    """쿠팡 Wing 데이터 변환 테스트.
    - coupang.wing.product.ProductOption
    - coupang.wing.product.ProductDetail
    - coupang.wing.product.ProductDownload
    - coupang.wing.product.RocketInventory
    - coupang.wing.product.RocketOption
    - coupang.wing.settlement.RocketSettlement
    - coupang.wing.settlement.RocketSettlementDownload
    """

    def vendor_id(self, reader: YamlReader) -> str:
        return reader("coupang.wing.0")["vendor_id"]

    def test_product_option(self, transformer_harness: Harness, options: YamlReader):
        """쿠팡 Wing 상품 목록을 변환하는 테스트."""
        from linkmerce.core.coupang.wing.product.transform import ProductOption
        _configs = options("coupang.wing.product_option")
        transformer_harness(ProductOption).transform(
            is_deleted = _configs.get("is_deleted", False),
        )

    def test_product_detail(self, transformer_harness: Harness, configs: YamlReader):
        """쿠팡 Wing 상품의 상세 정보를 변환하는 테스트."""
        from linkmerce.core.coupang.wing.product.transform import ProductDetail
        _configs = configs("coupang.wing.product_detail")
        transformer_harness(ProductDetail).transform(
            map_index = _configs["vendor_inventory_id"],
        )

    @pytest.mark.skip
    def test_product_download(self, transformer_harness: Harness, options: YamlReader, credentials: YamlReader):
        """쿠팡 Wing 상품 목록을 변환하는 테스트."""
        from linkmerce.core.coupang.wing.product.transform import ProductDownload
        _configs = options("coupang.wing.product_download")
        transformer_harness(ProductDownload).transform(
            vendor_id = self.vendor_id(credentials),
            is_deleted = _configs.get("is_deleted", False),
        )

    def test_rocket_inventory(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 로켓그로스 재고현황을 변환하는 테스트."""
        from linkmerce.core.coupang.wing.product.transform import RocketInventory
        transformer_harness(RocketInventory).transform(
            vendor_id = self.vendor_id(credentials),
        )

    def test_rocket_option(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 로켓그로스 재고현황을 변환하는 테스트."""
        from linkmerce.core.coupang.wing.product.transform import RocketOption
        transformer_harness(RocketOption).transform(
            vendor_id = self.vendor_id(credentials),
        )

    def test_rocket_settlement(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 로켓그로스 정산현황의 정산 리포트 목록을 변환하는 테스트."""
        from linkmerce.core.coupang.wing.settlement.transform import RocketSettlement
        transformer_harness(RocketSettlement).transform(
            vendor_id = self.vendor_id(credentials),
        )

    def test_rocket_settlement_download(self, transformer_harness: Harness, credentials: YamlReader):
        """쿠팡 로켓그로스 정산현황의 정산 리포트를 변환하는 테스트."""
        from linkmerce.core.coupang.wing.settlement.transform import RocketSettlementDownload
        harness = transformer_harness(RocketSettlementDownload)
        kwargs = dict(vendor_id = self.vendor_id(credentials))
        parser = ["RocketSalesParser", "RocketShippingParser"]

        for i, report_type in enumerate(["CATEGORY_TR", "WAREHOUSING_SHIPPING"]):
            obj, map_index = harness.load_extract(map_index=report_type)
            result = harness.parse(obj, report_type=report_type, skip_dump=True, **kwargs)
            harness.dump_result(result, parser=parser[i])
            harness.bulk_insert(result, report_type=report_type, skip_dump=(i == 0), **kwargs)


###################################################################
############################## Dable ##############################
###################################################################

@pytest.mark.dable
class TestDable:
    """데이블 데이터 변환 테스트.
    - dable.api.report.DailyReport
    """

    def test_report(self, transformer_harness: Harness):
        """데이블 광고 보고서를 보고서와 캠페인 데이터로 변환하는 테스트."""
        from linkmerce.core.dable.api.report.transform import DailyReport
        transformer_harness(DailyReport).transform()


###################################################################
############################### Ebay ##############################
###################################################################

@pytest.mark.ebay_ad
class TestAuctionAd:
    """AUCTION 광고센터 데이터 변환 테스트.
    - ebay.ad.report.AiReport
    - ebay.ad.report.CpcReport
    """

    def test_ai_report(self, transformer_harness: Harness, yesterday: dt.date):
        """AUCTION 광고센터 AI 매출형 상품별 리포트를 변환하는 테스트."""
        from linkmerce.core.ebay.ad.report.transform import AiReport
        transformer_harness(AiReport).transform(end_date=yesterday)

    def test_cpc_report(self, transformer_harness: Harness, yesterday: dt.date):
        """AUCTION 광고센터 파워클릭 상품별 리포트를 변환하는 테스트."""
        from linkmerce.core.ebay.ad.report.transform import CpcReport
        transformer_harness(CpcReport).transform(end_date=yesterday)


###################################################################
##################### Ebay - Gmarket Adcenter #####################
###################################################################

@pytest.mark.ebay_adcenter
class TestGmarketAdc:
    """Gmarket 광고센터 데이터 변환 테스트.
    - ebay.adcenter.management.CampaignGroup
    - ebay.adcenter.management.Campaign
    - ebay.adcenter.management.Adgroup
    - ebay.adcenter.report.Report
    - ebay.adcenter.report.ReportDownload
    """

    def test_campaign_group(self, transformer_harness: Harness):
        """Gmarket 광고센터 캠페인 목록을 변환하는 테스트."""
        from linkmerce.core.ebay.adcenter.management.transform import CampaignGroup
        transformer_harness(CampaignGroup).transform()

    def test_campaign(self, transformer_harness: Harness):
        """Gmarket 광고센터 캠페인 목록을 변환하는 테스트."""
        from linkmerce.core.ebay.adcenter.management.transform import Campaign
        transformer_harness(Campaign).transform()

    def test_adgroup(self, transformer_harness: Harness):
        """Gmarket 광고센터 광고그룹 목록을 변환하는 테스트."""
        from linkmerce.core.ebay.adcenter.management.transform import Adgroup
        transformer_harness(Adgroup).transform()

    def test_report(self, transformer_harness: Harness):
        """Gmarket 광고센터 상세 리포트를 변환하는 테스트."""
        from linkmerce.core.ebay.adcenter.report.transform import Report
        transformer_harness(Report).transform()

    def test_report_download(self, transformer_harness: Harness):
        """Gmarket 광고센터 상세 리포트 다운로드 결과를 변환하는 테스트."""
        from linkmerce.core.ebay.adcenter.report.transform import ReportDownload
        transformer_harness(ReportDownload).transform()


###################################################################
######################### Ebay - ESM PLUS #########################
###################################################################

@pytest.mark.ebay_esmplus
class TestEsmPlus:
    """ESM PLUS 데이터 변환 테스트.
    - ebay.esmplus.item.Item
    - ebay.esmplus.order.Order
    """

    def test_item(self, transformer_harness: Harness):
        """ESM PLUS 상품 목록을 변환하는 테스트."""
        from linkmerce.core.ebay.esmplus.item.transform import Item
        transformer_harness(Item).transform()

    def test_order(self, transformer_harness: Harness):
        """ESM PLUS 주문 내역을 변환하는 테스트."""
        from linkmerce.core.ebay.esmplus.order.transform import Order
        transformer_harness(Order).transform()


###################################################################
############################## Ecount #############################
###################################################################

@pytest.mark.ecount
class TestEcount:
    """이카운트 데이터 변환 테스트.
    - ecount.api.inventory.Inventory
    - ecount.api.product.Product
    """

    def test_inventory(self, transformer_harness: Harness):
        """이카운트 재고현황을 변환하는 테스트."""
        from linkmerce.core.ecount.api.inventory.transform import Inventory
        transformer_harness(Inventory).transform()

    def test_product(self, transformer_harness: Harness):
        """이카운트 품목등록 리스트를 변환하는 테스트."""
        from linkmerce.core.ecount.api.product.transform import Product
        transformer_harness(Product).transform()


###################################################################
########################### Google Ads ############################
###################################################################

@pytest.mark.google_ads
class TestGoogleAds:
    """구글 광고 데이터 변환 테스트.
    - google.api.ads.Campaign
    - google.api.ads.AdGroup
    - google.api.ads.Ad
    - google.api.ads.Insight
    - google.api.ads.Asset
    - google.api.ads.AssetView
    """

    def customer_id(self, reader: YamlReader) -> str:
        return reader("google.ads_api.0")["customer_id"]

    def test_campaign(self, transformer_harness: Harness, credentials: YamlReader):
        """구글 광고 캠페인 보고서를 변환하는 테스트."""
        from linkmerce.core.google.api.ads.transform import Campaign
        transformer_harness(Campaign).transform(
            customer_id = self.customer_id(credentials),
        )

    def test_ad_group(self, transformer_harness: Harness, credentials: YamlReader):
        """구글 광고그룹 보고서를 변환하는 테스트."""
        from linkmerce.core.google.api.ads.transform import AdGroup
        transformer_harness(AdGroup).transform(
            customer_id = self.customer_id(credentials),
        )

    def test_ad(self, transformer_harness: Harness, credentials: YamlReader):
        """구글 광고 소재 보고서를 변환하는 테스트."""
        from linkmerce.core.google.api.ads.transform import Ad
        transformer_harness(Ad).transform(
            customer_id = self.customer_id(credentials),
        )

    def test_insight(self, transformer_harness: Harness, credentials: YamlReader):
        """구글 광고 소재 보고서를 변환하는 테스트."""
        from linkmerce.core.google.api.ads.transform import Insight
        transformer_harness(Insight).transform(
            customer_id = self.customer_id(credentials),
        )

    def test_asset(self, transformer_harness: Harness, credentials: YamlReader):
        """구글 광고 애셋 보고서를 변환하는 테스트."""
        from linkmerce.core.google.api.ads.transform import Asset
        transformer_harness(Asset).transform(
            customer_id = self.customer_id(credentials),
        )

    def test_asset_view(self, transformer_harness: Harness, credentials: YamlReader):
        """구글 광고 소재-애셋 관계를 변환하는 테스트."""
        from linkmerce.core.google.api.ads.transform import AssetView
        transformer_harness(AssetView).transform(
            customer_id = self.customer_id(credentials),
        )


###################################################################
############################ Meta Ads #############################
###################################################################

@pytest.mark.meta_ads
class TestMetaAds:
    """메타 광고 데이터 변환 테스트.
    - meta.api.ads.Campaigns
    - meta.api.ads.Adsets
    - meta.api.ads.Ads
    - meta.api.ads.Insights
    """

    def account_id(self, reader: YamlReader) -> str:
        return reader("meta.marketing_api.0")["account_ids"][0]

    def test_campaigns(self, transformer_harness: Harness, credentials: YamlReader):
        """메타 광고 캠페인 보고서를 변환하는 테스트."""
        from linkmerce.core.meta.api.ads.transform import Campaigns
        transformer_harness(Campaigns).transform(
            account_id = self.account_id(credentials),
        )

    def test_adsets(self, transformer_harness: Harness, credentials: YamlReader):
        """메타 광고세트 보고서를 변환하는 테스트."""
        from linkmerce.core.meta.api.ads.transform import Adsets
        transformer_harness(Adsets).transform(
            account_id = self.account_id(credentials),
        )

    def test_ads(self, transformer_harness: Harness, credentials: YamlReader):
        """메타 광고 보고서를 변환하는 테스트."""
        from linkmerce.core.meta.api.ads.transform import Ads
        transformer_harness(Ads).transform(
            account_id = self.account_id(credentials),
        )

    def test_insights(self, transformer_harness: Harness, credentials: YamlReader):
        """메타 광고 성과 보고서를 변환하는 테스트."""
        from linkmerce.core.meta.api.ads.transform import Insights
        transformer_harness(Insights).transform(
            account_id = self.account_id(credentials),
        )


###################################################################
######################## Naver BrandConnect ########################
###################################################################

@pytest.mark.naver_connect
class TestNaverBrandConnect:
    """네이버 브랜드 커넥트 데이터 변환 테스트.
    - naver.brandconnect.sales.SalesPerformances
    """

    def test_sales_performances(self, transformer_harness: Harness, configs: YamlReader, yesterday: dt.date):
        """네이버 쇼핑 커넥트 상품별 판매 실적을 변환하는 테스트."""
        from linkmerce.core.naver.brandconnect.sales.transform import SalesPerformances
        _configs = configs("naver.brandconnect.sales_performances")
        harness = transformer_harness(SalesPerformances)
        harness.transform(
            space_id = _configs["space_id"],
            end_date = _configs.get("end_date", yesterday),
            map_index = _configs["space_id"],
        )


###################################################################
########################## Naver Search ###########################
###################################################################

@pytest.mark.naver_search
class TestNaverSearch:
    """네이버 검색 결과 변환 테스트.
    - naver.main.search.Search
    - naver.main.search.CafeTab
    - naver.main.search.CafeArticle
    """

    @pytest.mark.skip
    def test_search(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 통합검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.main.search.transform import Search
        if TYPE_CHECKING:
            class SearchHarness(TransformerHarness, Search):
                ...

        _configs = configs("naver.main.search")
        harness: SearchHarness = transformer_harness(Search)

        query, sep = _configs["query"], _configs.get("sep", '\n')
        obj, _ = harness.load_extract(map_index=query)
        sections = harness.parse(obj, mobile=_configs.get("mobile", True), sep=sep, map_index=query)

        harness.insert_serialized_sections(query, sections)
        summary = harness.summarize_sections(query, sections, sep)
        harness.bulk_insert(summary, map_index=query, render={"summary": harness.tables["summary"]})

    @pytest.mark.skip
    def test_cafe_tab(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 탭별 검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.main.search.transform import CafeTab
        _configs = configs("naver.main.search_tab")
        transformer_harness(CafeTab).transform(
            query = _configs["query"],
            map_index = _configs["query"],
        )

    @pytest.mark.skip
    def test_cafe_article(self, transformer_harness: Harness):
        """네이버 카페 게시글의 정보를 변환하는 테스트."""
        from linkmerce.core.naver.main.search.transform import CafeArticle
        transformer_harness(CafeArticle).transform()


###################################################################
######################### Naver Open API ##########################
###################################################################

@pytest.mark.naver_open_api
class TestNaverOpenApi:
    """네이버 오픈 API 검색 결과 변환 테스트.
    - naver.openapi.search.BlogSearch
    - naver.openapi.search.NewsSearch
    - naver.openapi.search.BookSearch
    - naver.openapi.search.CafeSearch
    - naver.openapi.search.KiNSearch
    - naver.openapi.search.ImageSearch
    - naver.openapi.search.ShopSearch
    - naver.openapi.search.ShopRank
    """

    def test_blog_search(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 블로그 검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.openapi.search.transform import BlogSearch
        _configs = configs("naver.openapi.blog_search")
        transformer_harness(BlogSearch).transform(
            query = _configs["query"],
            start = _configs.get("start", 1),
            map_index = _configs["query"],
        )

    def test_news_search(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 뉴스 검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.openapi.search.transform import NewsSearch
        _configs = configs("naver.openapi.news_search")
        transformer_harness(NewsSearch).transform(
            query = _configs["query"],
            start = _configs.get("start", 1),
            map_index = _configs["query"],
        )

    def test_book_search(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 책 검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.openapi.search.transform import BookSearch
        _configs = configs("naver.openapi.book_search")
        transformer_harness(BookSearch).transform(
            query = _configs["query"],
            start = _configs.get("start", 1),
            map_index = _configs["query"],
        )

    def test_cafe_search(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 카페글 검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.openapi.search.transform import CafeSearch
        _configs = configs("naver.openapi.cafe_search")
        transformer_harness(CafeSearch).transform(
            query = _configs["query"],
            start = _configs.get("start", 1),
            map_index = _configs["query"],
        )

    def test_kin_search(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 지식iN 검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.openapi.search.transform import KiNSearch
        _configs = configs("naver.openapi.kin_search")
        transformer_harness(KiNSearch).transform(
            query = _configs["query"],
            start = _configs.get("start", 1),
            map_index = _configs["query"],
        )

    def test_image_search(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 이미지 검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.openapi.search.transform import ImageSearch
        _configs = configs("naver.openapi.image_search")
        transformer_harness(ImageSearch).transform(
            query = _configs["query"],
            start = _configs.get("start", 1),
            map_index = _configs["query"],
        )

    def test_shopping_search(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 쇼핑 검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.openapi.search.transform import ShopSearch
        _configs = configs("naver.openapi.shopping_search")
        transformer_harness(ShopSearch).transform(
            query = _configs["query"],
            start = _configs.get("start", 1),
            map_index = _configs["query"],
        )

    def test_shopping_rank(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 쇼핑 검색 결과를 변환하는 테스트."""
        from linkmerce.core.naver.openapi.search.transform import ShopRank
        _configs = configs("naver.openapi.shopping_search")
        transformer_harness(ShopRank).transform(
            query = _configs["query"],
            start = _configs.get("start", 1),
            map_index = _configs["query"],
        )


###################################################################
########################### SabangNet #############################
###################################################################

@pytest.mark.sabangnet
class TestSabangNet:
    """사방넷 데이터 변환 테스트.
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

    def test_account(self, transformer_harness: Harness):
        """사방넷 쇼핑몰로그인 메뉴의 쇼핑몰 계정 목록을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.account.transform import Account
        for region_type in ["auto", "global"]:
            transformer_harness(Account).transform(map_index=region_type)

    def test_shop_normal(self, transformer_harness: Harness):
        """사방넷 쇼핑몰관리(일반) 메뉴의 일반 쇼핑몰 목록을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.account.transform import ShopNormal
        transformer_harness(ShopNormal).transform()

    def test_account_normal(self, transformer_harness: Harness):
        """사방넷 쇼핑몰 정보 보기 팝업의 일반 쇼핑몰 정보를 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.account.transform import AccountNormal
        transformer_harness(AccountNormal).transform()

    def test_order(self, transformer_harness: Harness):
        """사방넷 주문서확인처리 메뉴의 주문 내역을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.transform import Order
        transformer_harness(Order).transform()

    def test_order_download(self, transformer_harness: Harness, configs: YamlReader):
        """사방넷 주문서확인처리 메뉴의 주문 내역을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.transform import OrderDownload
        if TYPE_CHECKING:
            class OrderDownloadHarness(TransformerHarness, OrderDownload):
                ...

        _configs = configs("sabangnet.admin.order_download")
        harness: OrderDownloadHarness = transformer_harness(OrderDownload, download_type="order")

        params: dict = _configs["download_no"]
        for i, (name, no) in enumerate(params.items(), start=1):
            harness.set_fields(download_type=name)
            obj, map_index = harness.load_extract(map_index=name)
            result = harness.parse(obj, map_index=map_index)
            harness.bulk_insert(result, skip_dump=(i != len(params)))

    @pytest.mark.skip
    def test_order_status(self, transformer_harness: Harness):
        """사방넷 주문서확인처리 메뉴의 주문 내역에서 주문 상태에 따른 변경 날짜를 파싱해 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.transform import OrderStatus
        harness = transformer_harness(OrderStatus)
        for date_type in ["delivery_confirm_date", "cancel_dt", "rtn_dt", "chng_dt"]:
            harness.transform(date_type=date_type, map_index=date_type)

    def test_product_mapping(self, transformer_harness: Harness):
        """사방넷 품번코드매핑관리 메뉴의 매핑 내역을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.transform import ProductMapping
        transformer_harness(ProductMapping).transform()

    def test_sku_mapping(self, transformer_harness: Harness, configs: YamlReader):
        """사방넷 단품코드매핑관리 메뉴의 매핑문자열을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.order.transform import SkuMapping
        _configs = configs("sabangnet.admin.sku_mapping")
        transformer_harness(SkuMapping).transform(
            query = {"shop_id": _configs["shop_id"]},
        )

    def test_product(self, transformer_harness: Harness):
        """사방넷상품조회수정 메뉴의 상품 목록을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.transform import Product
        transformer_harness(Product).transform()

    def test_option(self, transformer_harness: Harness, configs: YamlReader):
        """사방넷상품조회수정 메뉴의 옵션 목록을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.transform import Option
        _configs = configs("sabangnet.admin.option")
        transformer_harness(Option).transform(
            map_index = _configs["product_id"],
        )

    def test_option_download(self, transformer_harness: Harness):
        """사방넷단품대량수정 메뉴의 옵션 목록을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.transform import OptionDownload
        transformer_harness(OptionDownload).transform()

    def test_add_product_group(self, transformer_harness: Harness):
        """사방넷추가상품관리 메뉴의 추가상품 그룹 목록을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.transform import AddProductGroup
        transformer_harness(AddProductGroup).transform()

    def test_add_product(self, transformer_harness: Harness, configs: YamlReader):
        """사방넷추가상품관리 메뉴의 추가상품 목록을 변환하는 테스트."""
        from linkmerce.core.sabangnet.admin.product.transform import AddProduct
        if TYPE_CHECKING:
            class AddProductHarness(TransformerHarness, AddProduct):
                ...

        _configs = configs("sabangnet.admin.add_product")
        harness: AddProductHarness = transformer_harness(AddProduct)

        kwargs = dict(map_index=_configs["group_id"])
        obj, _ = harness.load_extract(**kwargs)
        result = harness.parse(obj, **kwargs)
        harness.bulk_insert(result, params={"meta": harness.parse_metadata(obj)}, **kwargs)


###################################################################
########################## SearchAd API ###########################
###################################################################

@pytest.mark.searchad_api
class TestSearchAdApi:
    """네이버 검색광고 API 데이터 변환 테스트.
    - searchad.api.contract.TimeContract
    - searchad.api.contract.BrandNewContract
    - searchad.api.keyword.Keyword
    - searchad.api.report.Campaign
    - searchad.api.report.Adgroup
    - searchad.api.report.MasterAd
    - searchad.api.report.Media
    - searchad.api.report.AdvancedReport
    """

    def customer_id(self, reader: YamlReader) -> int | str:
        return reader("searchad.api.0")["customer_id"]

    def test_time_contract(self, transformer_harness: Harness):
        """네이버 브랜드검색 광고 계약기간 데이터를 변환하는 테스트."""
        from linkmerce.core.searchad.api.contract.transform import TimeContract
        transformer_harness(TimeContract).transform()

    def test_brand_new_contract(self, transformer_harness: Harness):
        """네이버 신제품검색 광고 계약기간 데이터를 변환하는 테스트."""
        from linkmerce.core.searchad.api.contract.transform import BrandNewContract
        transformer_harness(BrandNewContract).transform()

    def test_keyword(self, transformer_harness: Harness):
        """네이버 검색광고 키워드 도구의 연관키워드 조회 결과를 변환하는 테스트."""
        from linkmerce.core.searchad.api.keyword.transform import Keyword
        transformer_harness(Keyword).transform()

    def test_campaign(self, transformer_harness: Harness):
        """네이버 검색광고 캠페인 마스터 데이터를 변환하는 테스트."""
        from linkmerce.core.searchad.api.report.transform import Campaign
        transformer_harness(Campaign).transform()

    def test_adgroup(self, transformer_harness: Harness):
        """네이버 검색광고 광고그룹 마스터 데이터를 변환하는 테스트."""
        from linkmerce.core.searchad.api.report.transform import Adgroup
        transformer_harness(Adgroup).transform()

    def test_master_ad(self, transformer_harness: Harness, credentials: YamlReader):
        """모든 소재 유형의 네이버 검색광고 마스터 데이터를 변환하는 테스트."""
        from linkmerce.core.searchad.api.report.transform import MasterAd, AD_TABLE_KEYS
        if TYPE_CHECKING:
            class MasterAdHarness(TransformerHarness, MasterAd):
                ...

        harness: MasterAdHarness = transformer_harness(MasterAd)
        table_parser = harness.table_parser

        for report_type in table_parser.keys():
            tsv_data, _ = harness.load_extract(map_index=report_type)

            table_key, parser = table_parser[report_type]
            result = parser().transform(tsv_data)
            harness.dump_result(result, parser=parser, index=report_type)

            query_key = f"bulk_insert_{table_key}"
            harness.bulk_insert(result, query_key, render=harness.get_table(table_key), skip_dump=True)

        for table_key in AD_TABLE_KEYS[:4]:
            query_key = f"transform_{table_key}"
            params = {"customer_id": int(self.customer_id(credentials))}
            harness.insert_into(query_key, render=harness.tables, params=params)
        harness.dump_tables()

    @pytest.mark.skip
    def test_media(self, transformer_harness: Harness):
        """네이버 검색광고 광고매체 마스터 데이터를 변환하는 테스트."""
        from linkmerce.core.searchad.api.report.transform import Media
        transformer_harness(Media).transform()

    def test_advanced_report(self, transformer_harness: Harness, credentials: YamlReader, yesterday: dt.date):
        """다차원 보고서의 바탕이 되는 광고성과 및 전환 보고서를 변환하는 테스트."""
        from linkmerce.core.searchad.api.report.transform import AdvancedReport
        if TYPE_CHECKING:
            class AdvancedReportHarness(TransformerHarness, AdvancedReport):
                ...

        harness: AdvancedReportHarness = transformer_harness(AdvancedReport)
        table_parser = harness.table_parser

        for report_type in table_parser.keys():
            tsv_data, _ = harness.load_extract(map_index=report_type)

            table_key, parser = table_parser[report_type]
            result = parser().transform(tsv_data)
            harness.dump_result(result, parser=parser, index=report_type)

            query_key = f"bulk_insert_{table_key}"
            harness.bulk_insert(result, query_key, render=harness.get_table(table_key), skip_dump=True)

        query_key = "merge_insert"
        params = {"customer_id": int(self.customer_id(credentials)), "report_date": yesterday}
        harness.insert_into(query_key, render=harness.tables, params=params)
        harness.dump_tables()


###################################################################
######################## SearchAd Center ##########################
###################################################################

@pytest.mark.searchad_center
class TestSearchAdCenter:
    """네이버 광고주센터 데이터 변환 테스트.
    - searchad.center.exposure.ExposureDiagnosis
    - searchad.center.exposure.ExposureRank
    - searchad.center.report.DailyReport
    """

    def customer_id(self, reader: YamlReader) -> int | str:
        return reader("searchad.center.0")["customer_id"]

    def test_exposure_diagnosis(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 광고주센터에서 키워드별 노출 진단 결과를 변환하는 테스트."""
        from linkmerce.core.searchad.center.exposure.transform import ExposureDiagnosis
        _configs = configs("searchad.center.exposure_diagnosis")
        transformer_harness(ExposureDiagnosis).transform(
            keyword = _configs["keyword"],
            is_own = _configs.get("is_own"),
            map_index = _configs["keyword"],
        )

    def test_exposure_rank(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 광고주센터에서 키워드별 노출 진단 결과를 변환하는 테스트."""
        from linkmerce.core.searchad.center.exposure.transform import ExposureRank
        _configs = configs("searchad.center.exposure_diagnosis")
        transformer_harness(ExposureRank).transform(
            keyword = _configs["keyword"],
            is_own = _configs.get("is_own"),
            map_index = _configs["keyword"],
        )

    def test_daily_report(self, transformer_harness: Harness, credentials: YamlReader):
        """네이버 광고주센터에서 다차원 보고서를 변환하는 테스트."""
        from linkmerce.core.searchad.center.report.transform import DailyReport
        transformer_harness(DailyReport).transform(
            customer_id = self.customer_id(credentials),
        )


###################################################################
########################## SearchAd GFA ###########################
###################################################################

@pytest.mark.searchad_gfa
class TestSearchAdGfa:
    """네이버 성과형 디스플레이 광고 데이터 변환 테스트.
    - searchad.gfa.report.Campaign
    - searchad.gfa.report.AdSet
    - searchad.gfa.report.Creative
    - searchad.gfa.report.CampaignReport
    - searchad.gfa.report.CreativeReport
    """

    def account_no(self, reader: YamlReader) -> int | str:
        return reader("searchad.gfa.0")["account_no"]

    def test_campaign(self, transformer_harness: Harness, options: YamlReader):
        """네이버 성과형 디스플레이 광고 캠페인 목록을 변환하는 테스트."""
        from linkmerce.core.searchad.gfa.report.transform import Campaign
        _configs = options("searchad.gfa.campaign")
        transformer_harness(Campaign).transform(
            map_index = _configs.get("status", "RUNNABLE"),
        )

    def test_ad_set(self, transformer_harness: Harness, options: YamlReader, credentials: YamlReader):
        """네이버 성과형 디스플레이 광고 그룹 목록을 변환하는 테스트."""
        from linkmerce.core.searchad.gfa.report.transform import AdSet
        _configs = options("searchad.gfa.ad_set")
        transformer_harness(AdSet).transform(
            account_no = self.account_no(credentials),
            map_index = _configs.get("status", "ALL"),
        )

    def test_asset_group(self, transformer_harness: Harness, options: YamlReader, credentials: YamlReader):
        """네이버 성과형 디스플레이 광고 애셋 그룹 목록을 변환하는 테스트."""
        from linkmerce.core.searchad.gfa.report.transform import AssetGroup
        _configs = options("searchad.gfa.asset_group")
        transformer_harness(AssetGroup).transform(
            account_no = self.account_no(credentials),
            map_index = _configs.get("status", "ALL"),
        )

    def test_creative(self, transformer_harness: Harness, options: YamlReader, credentials: YamlReader):
        """네이버 성과형 디스플레이 광고 소재 목록을 변환하는 테스트."""
        from linkmerce.core.searchad.gfa.report.transform import Creative
        _configs = options("searchad.gfa.creative")
        transformer_harness(Creative).transform(
            account_no = self.account_no(credentials),
            map_index = _configs.get("status", "ALL"),
        )

    def test_campaign_report(self, transformer_harness: Harness, credentials: YamlReader):
        """네이버 성과형 디스플레이 광고 캠페인 성과 보고서를 변환하는 테스트."""
        from linkmerce.core.searchad.gfa.report.transform import CampaignReport
        transformer_harness(CampaignReport).transform(
            account_no = self.account_no(credentials),
            map_index = "campaign",
        )

    def test_asset_group_report(self, transformer_harness: Harness, credentials: YamlReader):
        """네이버 성과형 디스플레이 광고 소재 애셋 그룹 보고서를 변환하는 테스트."""
        from linkmerce.core.searchad.gfa.report.transform import AssetGroupReport
        transformer_harness(AssetGroupReport).transform(
            account_no = self.account_no(credentials),
            map_index = "asset_group",
        )

    def test_creative_report(self, transformer_harness: Harness, credentials: YamlReader):
        """네이버 성과형 디스플레이 광고 소재 성과 보고서를 변환하는 테스트."""
        from linkmerce.core.searchad.gfa.report.transform import CreativeReport
        transformer_harness(CreativeReport).transform(
            account_no = self.account_no(credentials),
            map_index = "creative",
        )


###################################################################
######################### SmartStore API ##########################
###################################################################

@pytest.mark.smartstore_api
class TestSmartstoreApi:
    """스마트스토어 커머스 API 데이터 변환 테스트.
    - smartstore.api.product.Product
    - smartstore.api.product.Option
    - smartstore.api.product.Category
    - smartstore.api.order.Order
    - smartstore.api.order.OrderTime
    - smartstore.api.order.OrderStatus
    - smartstore.api.settlement.Settlement
    """

    def channel_seq(self, reader: YamlReader) -> int | str:
        return reader("smartstore.api.0")["channel_seq"]

    def test_product(self, transformer_harness: Harness, credentials: YamlReader):
        """스마트스토어 상품 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.smartstore.api.product.transform import Product
        transformer_harness(Product).transform(
            channel_seq = self.channel_seq(credentials),
        )

    def test_option(self, transformer_harness: Harness, configs: YamlReader, credentials: YamlReader):
        """스마트스토어 채널 상품 조회 결과를 변환하는 테스트."""
        from linkmerce.core.smartstore.api.product.transform import Option
        _configs = configs("smartstore.api.option")
        transformer_harness(Option).transform(
            product_id = _configs["product_id"],
            channel_seq = self.channel_seq(credentials),
            map_index = _configs["product_id"],
        )

    def test_category(self, transformer_harness: Harness):
        """스마트스토어 전체 카테고리 조회 결과를 변환하는 테스트."""
        from linkmerce.core.smartstore.api.product.transform import Category
        transformer_harness(Category).transform()

    def test_order(self, transformer_harness: Harness):
        """스마트스토어 상품 주문 내역 조회 결과를 변환하는 테스트."""
        from linkmerce.core.smartstore.api.order.transform import Order
        transformer_harness(Order).transform()

    def test_order_time(self, transformer_harness: Harness, credentials: YamlReader):
        """스마트스토어 상품 주문 내역 조회 결과를 변환하는 테스트."""
        from linkmerce.core.smartstore.api.order.transform import OrderTime
        transformer_harness(OrderTime).transform(
            channel_seq = self.channel_seq(credentials),
        )

    def test_order_status(self, transformer_harness: Harness, credentials: YamlReader):
        """스마트스토어 변경 상품 주문 내역 조회 결과를 변환하는 테스트."""
        from linkmerce.core.smartstore.api.order.transform import OrderStatus
        transformer_harness(OrderStatus).transform(
            channel_seq = self.channel_seq(credentials),
        )

    def test_settlement(self, transformer_harness: Harness, credentials: YamlReader):
        """스마트스토어 건별 정산 내역 조회 결과를 변환하는 테스트."""
        from linkmerce.core.smartstore.api.settlement.transform import Settlement
        transformer_harness(Settlement).transform(
            channel_seq = self.channel_seq(credentials),
        )


###################################################################
###################### SmartStore Bizdata API #####################
###################################################################

@pytest.mark.ss_bizdata_api
class TestSmartstoreBizdataApi:
    """스마트스토어 API데이터솔루션(통계) 데이터 변환 테스트.
    - smartstore.api.bizdata.MarketingChannel
    """

    def channel_seq(self, reader: YamlReader) -> int | str:
        return reader("smartstore.bizdata.0")["channel_seq"]

    def test_marketing_channel(self, transformer_harness: Harness, credentials: YamlReader, yesterday: dt.date):
        """스마트스토어 사용자 정의 채널 상세 데이터를 변환하는 테스트."""
        from linkmerce.core.smartstore.api.bizdata.transform import MarketingChannel
        transformer_harness(MarketingChannel).transform(
            channel_seq = self.channel_seq(credentials),
            date = yesterday,
        )


###################################################################
##################### Shopping Partner Center #####################
###################################################################

@pytest.mark.ss_hcenter
class TestShoppingPartnerCenter:
    """네이버 쇼핑파트너센터 데이터 변환 테스트.
    - smartstore.hcenter.catalog.BrandCatalog
    - smartstore.hcenter.catalog.BrandProduct
    - smartstore.hcenter.catalog.BrandPrice
    - smartstore.hcenter.catalog.ProductCatalog
    - smartstore.hcenter.pageview.PageViewByDevice
    - smartstore.hcenter.pageview.PageViewByUrl
    - smartstore.hcenter.pageview.PageViewByProduct
    - smartstore.hcenter.sales.StoreSales
    - smartstore.hcenter.sales.CategorySales
    - smartstore.hcenter.sales.ProductSales
    - smartstore.hcenter.sales.AggregatedSales
    """

    eol_date = dt.date(2026, 2, 26)

    def test_brand_catalog(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 브랜드 카탈로그 목록을 변환하는 테스트."""
        from linkmerce.core.smartstore.hcenter.catalog.transform import BrandCatalog
        _configs = configs("smartstore.hcenter.brand_catalog")
        transformer_harness(BrandCatalog).transform(
            map_index = _configs["brand_ids"],
        )

    def test_brand_product(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 브랜드 상품 목록을 변환하는 테스트."""
        from linkmerce.core.smartstore.hcenter.catalog.transform import BrandProduct
        _configs = configs("smartstore.hcenter.brand_product")
        transformer_harness(BrandProduct).transform(
            mall_seq = _configs["mall_seq"],
            map_index = _configs["brand_ids"],
        )

    def test_brand_price(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 브랜드 상품 목록에서 판매가 변동을 추적하기 위한 가격 정보를 추출 및 적재하는 테스트."""
        from linkmerce.core.smartstore.hcenter.catalog.transform import BrandPrice
        _configs = configs("smartstore.hcenter.brand_product")
        transformer_harness(BrandPrice).transform(
            mall_seq = _configs["mall_seq"],
            map_index = _configs["brand_ids"],
        )

    def test_product_catalog(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 브랜드 상품 목록에서 카탈로그-상품 매핑 내역을 추출 및 적재하는 테스트."""
        from linkmerce.core.smartstore.hcenter.catalog.transform import ProductCatalog
        _configs = configs("smartstore.hcenter.brand_product")
        transformer_harness(ProductCatalog).transform(
            mall_seq = _configs["mall_seq"],
            map_index = _configs["brand_ids"],
        )

    def test_page_view_by_device(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 브랜드 스토어의 일별/기기별 방문 통계 데이터를 변환하는 테스트."""
        from linkmerce.core.smartstore.hcenter.pageview.transform import PageViewByDevice
        _configs = configs("smartstore.hcenter.page_view_by_device")
        transformer_harness(PageViewByDevice).transform(
            mall_seq = _configs["mall_seq"],
            map_index = _configs["mall_seq"],
        )

    def test_page_view_by_url(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 브랜드 스토어의 일별/URL별 방문 통계 데이터를 변환하는 테스트."""
        from linkmerce.core.smartstore.hcenter.pageview.transform import PageViewByUrl
        _configs = configs("smartstore.hcenter.page_view_by_url")
        transformer_harness(PageViewByUrl).transform(
            mall_seq = _configs["mall_seq"],
            map_index = _configs["mall_seq"],
        )

    def test_page_view_by_product(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 브랜드 스토어의 일별/URL별 방문 통계 데이터를 일별/상품별 데이터로 변환하는 테스트."""
        from linkmerce.core.smartstore.hcenter.pageview.transform import PageViewByProduct
        _configs = configs("smartstore.hcenter.page_view_by_url")
        transformer_harness(PageViewByProduct).transform(
            mall_seq = _configs["mall_seq"],
            map_index = _configs["mall_seq"],
        )

    def test_store_sales(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 스토어의 일간 매출 데이터를 변환하는 테스트."""
        from linkmerce.core.smartstore.hcenter.sales.transform import StoreSales
        _configs = configs("smartstore.hcenter.store_sales")
        transformer_harness(StoreSales).transform(
            mall_seq = _configs["mall_seq"],
            end_date = self.eol_date,
            map_index = _configs["mall_seq"],
        )

    def test_category_sales(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 스토어의 일간/카테고리별 매출 데이터를 변환하는 테스트."""
        from linkmerce.core.smartstore.hcenter.sales.transform import CategorySales
        _configs = configs("smartstore.hcenter.category_sales")
        transformer_harness(CategorySales).transform(
            mall_seq = _configs["mall_seq"],
            end_date = self.eol_date,
            map_index = _configs["mall_seq"],
        )

    def test_product_sales(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 스토어의 일간/상품별 매출 데이터를 변환하는 테스트."""
        from linkmerce.core.smartstore.hcenter.sales.transform import ProductSales
        _configs = configs("smartstore.hcenter.product_sales")
        transformer_harness(ProductSales).transform(
            mall_seq = _configs["mall_seq"],
            end_date = self.eol_date,
            map_index = _configs["mall_seq"],
        )

    def test_aggregated_sales(self, transformer_harness: Harness, configs: YamlReader):
        """네이버 스토어의 일간/상품별 매출 데이터를 변환하는 테스트."""
        from linkmerce.core.smartstore.hcenter.sales.transform import AggregatedSales
        _configs = configs("smartstore.hcenter.product_sales")
        transformer_harness(AggregatedSales).transform(
            mall_seq = _configs["mall_seq"],
            start_date = self.eol_date,
            end_date = self.eol_date,
            map_index = _configs["mall_seq"],
        )


###################################################################
############################ Tiktok Ads ###########################
###################################################################

@pytest.mark.tiktok_ads
class TestTikTokAds:
    """틱톡 광고 데이터 변환 테스트."""

    def advertiser_id(self, reader: YamlReader) -> int | str:
        return reader("tiktok.business_api.0")["advertiser_id"]

    def test_campaign(self, transformer_harness: Harness):
        """틱톡 캠페인 목록을 변환하는 테스트."""
        from linkmerce.core.tiktok.api.ads.management.transform import Campaign
        transformer_harness(Campaign).transform()

    def test_adgroup(self, transformer_harness: Harness):
        """틱톡 광고 그룹 목록을 변환하는 테스트."""
        from linkmerce.core.tiktok.api.ads.management.transform import Adgroup
        transformer_harness(Adgroup).transform()

    def test_ad(self, transformer_harness: Harness):
        """틱톡 광고 목록을 변환하는 테스트."""
        from linkmerce.core.tiktok.api.ads.management.transform import Ad
        transformer_harness(Ad).transform()

    def test_sync_report(self, transformer_harness: Harness, credentials: YamlReader):
        """틱톡 실시간 광고 성과를 변환하는 테스트."""
        from linkmerce.core.tiktok.api.ads.report.transform import SyncReport
        transformer_harness(SyncReport).transform(
            advertiser_id = self.advertiser_id(credentials),
        )

    def test_async_report(self, transformer_harness: Harness, credentials: YamlReader):
        """틱톡 대용량 광고 보고서를 변환하는 테스트."""
        from linkmerce.core.tiktok.api.ads.report.transform import AsyncReport
        transformer_harness(AsyncReport).transform(
            advertiser_id = self.advertiser_id(credentials),
        )


###################################################################
######################## Toss Shopping API ########################
###################################################################

@pytest.mark.toss_api
class TestTossApi:
    """토스쇼핑 API 데이터 변환 테스트.
    - toss.api.product.Product
    - toss.api.product.Item
    - toss.api.order.Order
    - toss.api.settlement.Settlement
    """

    def merchant_id(self, reader: YamlReader) -> int | str:
        return reader("toss.shopping_api.0")["merchant_id"]

    def test_product(self, transformer_harness: Harness, credentials: YamlReader):
        """토스쇼핑 상품 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.toss.api.product.transform import Product
        transformer_harness(Product).transform(
            merchant_id = self.merchant_id(credentials),
        )

    def test_product_detail(self, transformer_harness: Harness, configs: YamlReader):
        """토스쇼핑 상품 상세 정보 조회 결과를 변환하는 테스트."""
        from linkmerce.core.toss.api.product.transform import ProductDetail
        _configs = configs("toss.api.product_detail")
        transformer_harness(ProductDetail).transform(
            map_index = _configs["product_id"],
        )

    def test_item(self, transformer_harness: Harness, configs: YamlReader, credentials: YamlReader):
        """토스쇼핑 상품 옵션 목록 조회 결과를 변환하는 테스트."""
        from linkmerce.core.toss.api.product.transform import Item
        _configs = configs("toss.api.item")
        transformer_harness(Item).transform(
            merchant_id = self.merchant_id(credentials),
            map_index = _configs["product_id"],
        )

    def test_order(self, transformer_harness: Harness, credentials: YamlReader):
        """토스쇼핑 주문 내역 조회 결과를 변환하는 테스트."""
        from linkmerce.core.toss.api.order.transform import Order
        transformer_harness(Order).transform(
            merchant_id = self.merchant_id(credentials),
        )

    def test_settlement(self, transformer_harness: Harness):
        """토스쇼핑 정산 내역 조회 결과를 변환하는 테스트."""
        from linkmerce.core.toss.api.settlement.transform import Settlement
        transformer_harness(Settlement).transform()


###################################################################
########################## Toss Shopping ##########################
###################################################################

@pytest.mark.toss_shopping
class TestTossShopping:
    """토스쇼핑 데이터 변환 테스트.
    - toss.shopping.ads.Campaign
    - toss.shopping.ads.AdSet
    - toss.shopping.ads.Ad
    - toss.shopping.ads.PerformanceReport
    - toss.shopping.order.Order
    """

    def merchant_id(self, reader: YamlReader) -> int | str:
        return reader("toss.shopping.0")["merchant_id"]

    def test_campaign(self, transformer_harness: Harness, credentials: YamlReader):
        """토스쇼핑 광고 캠페인 목록을 변환하는 테스트."""
        from linkmerce.core.toss.shopping.ads.transform import Campaign
        transformer_harness(Campaign).transform(
            merchant_id = self.merchant_id(credentials),
        )

    def test_ad_set(self, transformer_harness: Harness, configs: YamlReader, credentials: YamlReader):
        """토스쇼핑 광고세트 목록을 변환하는 테스트."""
        from linkmerce.core.toss.shopping.ads.transform import AdSet
        _configs = configs("toss.shopping.ad_set")
        transformer_harness(AdSet).transform(
            merchant_id = self.merchant_id(credentials),
            map_index = _configs["campaign_id"],
        )

    def test_ad(self, transformer_harness: Harness, configs: YamlReader, credentials: YamlReader):
        """토스쇼핑 광고 목록을 변환하는 테스트."""
        from linkmerce.core.toss.shopping.ads.transform import Ad
        _configs = configs("toss.shopping.ad")
        index = "{},{}".format(_configs["ad_target"]["campaign_id"], _configs["ad_target"]["ad_set_id"])
        transformer_harness(Ad).transform(
            merchant_id = self.merchant_id(credentials),
            ad_target = {
                "campaign_id": _configs["ad_target"]["campaign_id"],
                "ad_set_id": _configs["ad_target"]["ad_set_id"],
            },
            map_index = index,
        )

    def test_performance_report(self, transformer_harness: Harness, credentials: YamlReader):
        """토스쇼핑 광고 성과 보고서를 변환하는 테스트."""
        from linkmerce.core.toss.shopping.ads.transform import PerformanceReport
        transformer_harness(PerformanceReport).transform(
            merchant_id = self.merchant_id(credentials),
        )

    def test_order(self, transformer_harness: Harness, credentials: YamlReader):
        """토스쇼핑 주문 내역 조회 결과를 변환하는 테스트."""
        from linkmerce.core.toss.shopping.order.transform import Order
        transformer_harness(Order).transform(
            merchant_id = self.merchant_id(credentials),
        )
