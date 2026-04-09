# language: ru
@delta
Feature: S3DeltaSink — материализация CDC событий в Delta Lake

  Spark CDC Materializer принимает поток Debezium-событий и записывает
  изменения (INSERT / UPDATE / DELETE) в Delta-таблицу на S3 (в тестах —
  на локальной ФС). MERGE-логика обеспечивает идемпотентность; schema
  evolution добавляет новые колонки без ручного DDL.

  # ── Создание таблицы ────────────────────────────────────────────────────────

  Scenario: Первый batch создаёт Delta-таблицу
    Given целевая Delta таблица "public"."delta_products" с первичным ключом "sku"
    When в Delta sink поступает INSERT с полями sku="P001", name="Widget", price=9.99
    And в Delta sink поступает INSERT с полями sku="P002", name="Gadget", price=19.99
    Then Delta таблица "public"."delta_products" существует
    And Delta таблица "public"."delta_products" содержит 2 строки

  # ── MERGE / Upsert ──────────────────────────────────────────────────────────

  Scenario: UPDATE выполняет MERGE и обновляет строку
    Given целевая Delta таблица "public"."delta_orders" с первичным ключом "id"
    When в Delta sink поступает INSERT с id=1 и status="NEW"
    And в Delta sink поступает INSERT с id=2 и status="NEW"
    And в Delta sink поступает UPDATE: id=1, status меняется с "NEW" на "SHIPPED"
    And в Delta sink поступает INSERT с id=3 и status="NEW"
    Then Delta таблица "public"."delta_orders" содержит 3 строки
    And в Delta таблице "public"."delta_orders" строка id=1 имеет status="SHIPPED"
    And в Delta таблице "public"."delta_orders" строка id=2 имеет status="NEW"

  # ── Schema evolution ────────────────────────────────────────────────────────

  Scenario: Новая колонка добавляется через Delta schema evolution
    Given целевая Delta таблица "public"."delta_customers" с первичным ключом "id"
    When в Delta sink поступает INSERT с id=1 и name="Alice" без колонки email
    And затем в Delta sink приходит INSERT с новой колонкой email: id=2, name="Bob", email="bob@x.com"
    Then в Delta таблице "public"."delta_customers" есть колонка "email"
    And в Delta таблице "public"."delta_customers" строка id=2 имеет email="bob@x.com"

  # ── Soft delete ─────────────────────────────────────────────────────────────

  Scenario: SOFT DELETE помечает строку флагом _cdc_deleted
    Given целевая Delta таблица "soft"."delta_items" со стратегией удаления "SOFT"
    When в Delta sink поступает INSERT с id=1 и name="Item-A" без колонки email
    And в Delta sink поступает INSERT с id=2 и name="Item-B" без колонки email
    And в Delta sink поступает DELETE для id=1 с name="Item-A"
    Then в Delta таблице "soft"."delta_items" строка id=1 имеет _cdc_deleted=true
    And Delta таблица "soft"."delta_items" содержит 2 строки

  # ── Hard delete ─────────────────────────────────────────────────────────────

  Scenario: HARD DELETE физически удаляет строку из Delta
    Given целевая Delta таблица "hard"."delta_events" со стратегией удаления "HARD"
    When в Delta sink поступает INSERT с id=1 и status="CLICK"
    And в Delta sink поступает INSERT с id=2 и status="VIEW"
    And в Delta sink поступает DELETE для id=1
    Then Delta таблица "hard"."delta_events" содержит 1 строку
    And в Delta таблице "hard"."delta_events" строка id=1 отсутствует

  # ── CDC metadata ────────────────────────────────────────────────────────────

  Scenario: CDC метаданные _cdc_op и _cdc_ts_ms записываются в строки
    Given целевая Delta таблица "meta"."delta_log" с первичным ключом "id"
    When в Delta sink поступает INSERT с id=1, data="hello"
    Then в Delta таблице "meta"."delta_log" строка id=1 имеет _cdc_op="c"
    And в Delta таблице "meta"."delta_log" строка id=1 имеет _cdc_ts_ms > 0
