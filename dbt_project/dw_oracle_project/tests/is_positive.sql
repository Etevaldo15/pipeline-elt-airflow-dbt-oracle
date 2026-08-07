-- Este teste falha se encontrar alguma quantidade negativa no staging
SELECT ID_VENDA, QUANTIDADE
FROM {{ ref('stg_vendas_raw') }}
WHERE QUANTIDADE <= 0
