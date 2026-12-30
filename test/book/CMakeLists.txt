# SPDX-License-Identifier: Apache-2.0
oeme_add_test(orders_bucket_naive_test orders_bucket_naive_test.cpp)
oeme_add_test(bucket_id_index_test bucket_id_index_test.cpp)
oeme_add_test(art_price_index_test art_price_index_test.cpp)
oeme_add_test(price_ladder_test price_ladder_test.cpp)

foreach(book naive lean lean_keyed)
    if(book STREQUAL "naive")
        set(book_class OrderBookNaive)
    elseif(book STREQUAL "lean")
        set(book_class OrderBookLean)
    else()
        set(book_class KeyedLeanBook)
    endif()

    oeme_add_test(order_book_${book}_test order_book_test.cpp)
    target_compile_definitions(order_book_${book}_test
        PRIVATE OEME_BOOK_UNDER_TEST=${book_class})

    oeme_add_test(order_book_${book}_modify_test
        order_book_modify_test.cpp
        order_book_modify_iceberg_stop_test.cpp
        order_book_modify_rules_test.cpp
        order_book_modify_changes_test.cpp
        order_book_auction_test.cpp)
    target_compile_definitions(order_book_${book}_modify_test
        PRIVATE OEME_BOOK_UNDER_TEST=${book_class})
endforeach()

oeme_add_test(order_book_cross_test order_book_cross_test.cpp)
oeme_add_test(order_book_cross_keyed_test order_book_cross_test.cpp)
target_compile_definitions(order_book_cross_keyed_test PRIVATE OEME_CROSS_ID_HASH_KEY=0x5EED0F1DC0FFEEULL)
