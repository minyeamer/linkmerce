from __future__ import annotations

from linkmerce.core.toss.api import TossShoppingApi

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Sequence


class Product(TossShoppingApi):
    """토스쇼핑 상품 목록을 수집하는 클래스.

    - **Menu**: 상품 > 내 상품
    - **API**: https://shopping-fep.toss.im/api/v3/shopping-fep/products/v2
    - **Docs**: https://shopping-docs.toss.im/dev/api-2/product#get-api-v3-shopping-fep-products-v2
    - **Referer**: https://shopping-seller.toss.im/products

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key

    **NOTE** 인스턴스 생성 시 `options` 인자로 `CursorAll` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`
    """

    path = "/products/v2"
    default_options = {"CursorAll": {"request_delay": 0.3}}

    @TossShoppingApi.with_session
    @TossShoppingApi.with_token
    def extract(self, **kwargs) -> list[dict]:
        """등록된 상품 목록을 JSON 형식으로 반환한다.

        Returns
        -------
        list[dict]
            등록된 상품 목록
        """
        return self.cursor_all(self.request_json, self.get_next_cursor).run()

    def get_next_cursor(self, response: dict, **kwargs) -> str | None:
        success = response.get("success") or dict()
        return success.get("nextToken") if success.get("hasNext") else None

    def build_request_params(
            self,
            next_cursor: str | None = None,
            page_size: int = 1000,
            **kwargs
        ) -> dict:
        return {
            "size": page_size,
            **({"nextToken": next_cursor} if next_cursor else dict()),
        }


class ProductDetail(TossShoppingApi):
    """토스쇼핑 상품 상세 정보를 수집하는 클래스.

    - **Menu**: 상품 > 내 상품 > 상품 상세
    - **API**: https://shopping-fep.toss.im/api/v3/shopping-fep/products/{product_id}/v3
    - **Docs**: https://shopping-docs.toss.im/dev/api-2/product#get-api-v3-shopping-fep-products-productid-v3
    - **Referer**: https://shopping-seller.toss.im/products/{product_id}

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key

    **NOTE** 인스턴스 생성 시 `options` 인자로 `CursorAll` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`

    **NOTE** 인스턴스 생성 시 `options` 인자로 `RequestEach` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        상품별 요청 간 대기 시간(초). 기본값은 `0.3`
    tqdm_options: dict | None
        반복 요청 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수
    """

    path = "/products/{product_id}/v3"
    default_options = {"RequestEach": {"request_delay": 0.3}}

    @TossShoppingApi.with_session
    @TossShoppingApi.with_token
    def extract(self, product_id: int | str | Sequence[int | str], **kwargs) -> dict | list[dict]:
        """상품 ID별 상품 상세 정보를 조회해 JSON 형식으로 반환한다.

        Parameters
        ----------
        product_id: int | str | Sequence[int | str]
            상품 ID. 단일 값 또는 배열

        Returns
        -------
        dict | list[dict]
            상품 목록. `product_id` 타입에 따라 반환 타입이 다르다.
                - `product_id`가 `int | str` 타입일 때 -> `dict`
                - `product_id`가 `Iterable[int | str]` 타입일 때 -> `list[dict]`
        """
        return (self.request_each(self.request_json)
                .expand(product_id=product_id)
                .run())

    def build_request_message(self, product_id: int | str, **kwargs) -> dict:
        """상품ID를 상세 조회 경로에 붙인다."""
        path = self.path.format(product_id=str(product_id))
        kwargs["url"] =  self.concat_path(self.origin, path)
        return super().build_request_message(**kwargs)


class Item(TossShoppingApi):
    """토스쇼핑 상품 옵션 목록을 수집하는 클래스.

    - **Menu**: 상품 > 내 상품 > 상품 상세
    - **API**: https://shopping-fep.toss.im/api/v3/shopping-fep/product-items/grouped-by-products
    - **Docs**: https://shopping-docs.toss.im/dev/api-2/product#get-api-v3-shopping-fep-product-items-grouped-by-products
    - **Referer**: https://shopping-seller.toss.im/products/{product_id}

    Attributes
    ----------
    **NOTE** 인스턴스 생성 시 `configs` 인자로 아래 설정값들을 반드시 전달해야 한다.

    access_key: str
        토스쇼핑 어드민을 통해 발급받은 access key
    secret_key: str
        토스쇼핑 어드민을 통해 발급받은 secret key

    **NOTE** 인스턴스 생성 시 `options` 인자로 `CursorAll` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        커서 요청 간 대기 시간(초). 기본값은 `0.3`

    **NOTE** 인스턴스 생성 시 `options` 인자로 `RequestEachCursor` Task 옵션을 전달할 수 있다.

    request_delay: float | int | tuple[int, int]
        상품 ID 그룹별 요청 간 대기 시간(초). 기본값은 `0.3`
    tqdm_options: dict | None
        반복 요청 작업의 진행도를 출력하는 `tqdm`에 전달할 매개변수
    """

    path = "/product-items/grouped-by-products"
    default_options = {
        "CursorAll": {"request_delay": 0.3},
        "RequestEachCursor": {"request_delay": 0.3},
    }

    @TossShoppingApi.with_session
    @TossShoppingApi.with_token
    def extract(self, product_ids: Sequence[int | str], **kwargs) -> list[dict]:
        """상품 ID 목록을 100개 그룹 별로 검색해 JSON 형식으로 반환한다.

        Parameters
        ----------
        product_ids: Sequence[int | str]
            검색할 상품 ID 목록

        Returns
        -------
        list[dict]
            상품 옵션 목록
        """
        return (self.request_each_cursor(self.request_json, context=self.batch_product_ids(product_ids))
                .all_cursor(self.get_next_cursor)
                .run())

    def batch_product_ids(self, product_ids: Sequence[int | str]) -> list[dict]:
        """상품 ID 목록을 100개 단위로 묶어서 매개변수 목록 형태로 반환한다."""
        product_id_batches = [product_ids[index:index + 100] for index in range(0, len(product_ids), 100)]
        return [{"product_ids": product_ids} for product_ids in product_id_batches]

    def get_next_cursor(self, response: dict, **kwargs) -> int | None:
        success = response.get("success") or dict()
        return success.get("nextCursor") if success.get("hasNext") else None

    def build_request_params(
            self,
            product_ids: Sequence[int | str],
            next_cursor: int | None = None,
            page_size: int = 50,
            **kwargs
        ) -> dict:
        return {
            "productIds": product_ids,
            "pageSize": page_size,
            **({"nextCursor": next_cursor} if next_cursor is not None else dict()),
        }
