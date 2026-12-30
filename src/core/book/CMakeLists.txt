# SPDX-License-Identifier: Apache-2.0

oeme_add_core_module(book
    SOURCES
        art_price_index.cpp
        price_ladder.cpp
        orders_bucket_naive.cpp
        order_book_naive.cpp
        order_book_lean.cpp
    HEADERS
        art_price_index.hpp
        bucket_id_index.hpp
        order_book.hpp
        order_book_lean.hpp
        order_book_naive.hpp
        orders_bucket_naive.hpp
        price_ladder.hpp
    DEPENDS
        oeme::model)
