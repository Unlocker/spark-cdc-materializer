# language: ru
@jdbc
Feature: JdbcSink — материализация CDC событий в PostgreSQL

  Spark CDC Materializer принимает поток Debezium-событий и записывает
  изменения (INSERT / UPDATE / DELETE) в целевую PostgreSQL таблицу через JDBC.
  При изменении схемы источника колонки добавляются автоматически через
  ALTER TABLE ADD COLUMN IF NOT EXISTS.

  # ПРИМЕЧАНИЕ: каждый сценарий использует собственную таблицу, чтобы
  # избежать загрязнения данных между сценариями (PostgreSQL контейнер
  # разделяется между сценариями как статический ресурс).

  # ── INSERT ──────────────────────────────────────────────────────────────────

  Scenario: INSERT создаёт строки в PostgreSQL
    Given целевая таблица JDBC "public"."jdbc_insert_test" с первичным ключом "id"
    When в JDBC sink поступает INSERT с полями id=1 и name="Alice"
    And в JDBC sink поступает INSERT с полями id=2 и name="Bob"
    Then в PostgreSQL таблице "public"."jdbc_insert_test" должно быть 2 строки
    And в PostgreSQL таблице "public"."jdbc_insert_test" строка id=1 имеет name="Alice"
    And в PostgreSQL таблице "public"."jdbc_insert_test" строка id=2 имеет name="Bob"

  # ── UPDATE / UPSERT ─────────────────────────────────────────────────────────

  Scenario: UPDATE обновляет существующую строку
    Given целевая таблица JDBC "public"."jdbc_update_test" с первичным ключом "id"
    When в JDBC sink поступает INSERT с полями id=10 и name="Charlie"
    And в JDBC sink поступает UPDATE: id=10, name меняется с "Charlie" на "Charlie-Updated"
    Then в PostgreSQL таблице "public"."jdbc_update_test" строка id=10 имеет name="Charlie-Updated"

  # ── DELETE ──────────────────────────────────────────────────────────────────

  Scenario: DELETE физически удаляет строку
    Given целевая таблица JDBC "public"."jdbc_delete_test" с первичным ключом "id"
    When в JDBC sink поступает INSERT с полями id=99 и name="ToDelete"
    And в JDBC sink поступает DELETE для id=99 и name="ToDelete"
    Then в PostgreSQL таблице "public"."jdbc_delete_test" строка id=99 отсутствует

  # ── Schema evolution ────────────────────────────────────────────────────────

  Scenario: Новая колонка добавляется автоматически через ALTER TABLE
    Given целевая таблица JDBC "public"."jdbc_schema_test" с первичным ключом "id"
    When в JDBC sink поступает INSERT с колонками id=1, login="admin" и без email
    And затем приходит INSERT с новой колонкой email: id=2, login="user1", email="u@x.com"
    Then в PostgreSQL таблице "public"."jdbc_schema_test" есть колонка "email"
    And в PostgreSQL таблице "public"."jdbc_schema_test" строка id=2 имеет email="u@x.com"

  # ── Idempotency ─────────────────────────────────────────────────────────────

  Scenario: Повторная обработка одного batch не дублирует строки
    Given целевая таблица JDBC "public"."jdbc_idem_test" с первичным ключом "id"
    When один и тот же batch обрабатывается дважды с id=1 и val="A"
    Then в PostgreSQL таблице "public"."jdbc_idem_test" строка id=1 существует ровно 1 раз
