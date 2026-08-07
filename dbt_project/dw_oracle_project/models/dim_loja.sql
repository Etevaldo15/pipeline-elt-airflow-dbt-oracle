{{ config(materialized='table') }}
SELECT ID_LOJA, NOME_LOJA, REGIAO FROM STG_LOJAS
