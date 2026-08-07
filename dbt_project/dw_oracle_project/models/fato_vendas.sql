{{ config(materialized='incremental', unique_key='ID_VENDA') }}

SELECT 
    ID_VENDA,
    DATA_VENDA,
    ID_PRODUTO,
    ID_CLIENTE,
    ID_LOJA,
    QUANTIDADE,
    PRECO_UNITARIO,
    DESCONTO,
    ROUND((QUANTIDADE * PRECO_UNITARIO * (1 - (DESCONTO / 100))), 2) AS VALOR_TOTAL
FROM {{ ref('stg_vendas_raw') }}

{% if is_incremental() %}
  WHERE ID_VENDA > (SELECT MAX(ID_VENDA) FROM {{ this }})
{% endif %}
