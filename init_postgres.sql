-- Tabela de Produtos
CREATE TABLE IF NOT EXISTS produtos (
    id_produto INT PRIMARY KEY,
    nome_produto VARCHAR(100),
    categoria VARCHAR(50),
    preco_catalogo NUMERIC(10,2)
);

-- Tabela de Clientes
CREATE TABLE IF NOT EXISTS clientes (
    id_cliente INT PRIMARY KEY,
    nome_cliente VARCHAR(100),
    cidade VARCHAR(50),
    estado VARCHAR(50)
);

-- Tabela de Lojas
CREATE TABLE IF NOT EXISTS lojas (
    id_loja INT PRIMARY KEY,
    nome_loja VARCHAR(100),
    regiao VARCHAR(50)
);

-- Tabela de Vendas (Fato OLTP)
CREATE TABLE IF NOT EXISTS vendas (
    id_venda SERIAL PRIMARY KEY,
    data_venda TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    id_produto INT REFERENCES produtos(id_produto),
    id_cliente INT REFERENCES clientes(id_cliente),
    id_loja INT REFERENCES lojas(id_loja),
    quantidade INT,
    preco_unitario NUMERIC(10,2),
    desconto NUMERIC(5,2)
);

-- Inserir Dados de Produção
INSERT INTO produtos VALUES (101, 'Laptop Pro 15', 'Eletrónicos', 1299.99), (102, 'Smartphone X', 'Eletrónicos', 899.99), (103, 'Auriculares', 'Acessórios', 149.99);
INSERT INTO clientes VALUES (501, 'João Silva', 'Lisboa', 'Lisboa'), (502, 'Maria Santos', 'Porto', 'Porto');
INSERT INTO lojas VALUES (10, 'Loja Central', 'Sul'), (20, 'Loja Norte', 'Norte');
INSERT INTO vendas (id_produto, id_cliente, id_loja, quantidade, preco_unitario, desconto) VALUES 
(101, 501, 10, 2, 1299.99, 5.00),
(102, 502, 20, 1, 899.99, 0.00),
(103, 501, 20, 5, 149.99, 10.00);
