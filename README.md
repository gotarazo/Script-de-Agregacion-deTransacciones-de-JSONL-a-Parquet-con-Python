# Script de agregación de transacciones
Agrega datos de transacciones de un archivo de líneas JSON y genera un archivo Parquet con estadísticas agrupadas.

# Características
- Lee archivos de transacciones JSONL
- Agrupa por `bin` y `created_at`
- Cuenta las transacciones con `status == "APPROVED"`
- Suma `amount_in_cents` por grupo
- Salida en formato Parquet

# Requisitos
- Python 3.7+
- pandas
- pyarrow

# Instalación
```bash
pip install -r requirements.txt
```

# Uso
```bash
python aggregate_transactions.py --input <input.jsonl> --output <output.parquet>
```

# Opciones
- `--input, -i`: Ruta al archivo JSONL de entrada (obligatorio)
- `--output, -o`: Ruta al archivo Parquet de salida (obligatorio)
- `--chunksize, -c`: Tamaño del fragmento de lectura para archivos grandes (predeterminado: 20000)
- `--verbose, -v`: Habilitar registro detallado

# Ejemplo
```bash
python ScriptDeAgregacionDeTransacciones.py -i transactions_50k.jsonl -o VistaDeResumenDeSalida.parquet -v
```

# Formato de salida
El archivo Parquet contiene las siguientes columnas:

|         Columna         |  Tipo  |                   Descripción                   |
|-------------------------|--------|-------------------------------------------------|
|`BIN`                    | cadena | BIN de tarjeta de pago                          |
|`Dia`                    | cadena | Marca de tiempo de las transacciones            |
|`Transacciones_Aprovadas`| int64  | Recuento de transacciones aprobadas en el grupo |
|`Monto_Total_Aprovado`   | int64  | Suma de montos aprovados en el grupo (por dia)  |