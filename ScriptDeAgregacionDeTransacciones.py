#!/usr/bin/env python3
'''Este Script agrega transacciones desde un archivo JSONL (de lineas) y las guarda como un archivo de tipo Parquet.
Las salidas estan agrupadas por los campos: 'BIN' (Bank Identification Number), -campo anidado desde ['payment_method_type']['extra']['bin']-
y 'Dia' (de las transacciones asociadas a cada BIN), a partir del campo 'created_at' de tipo fecha. Calculando:
- La cantidad de transacciones aprobadas por dia (Recuento de 'status' == 'APPROVED') y
- La suma del monto total de importes aprovados por dia (en centavos)

Uso: ScriptDeAgregacionDeTransacciones.py -i --input <transactions_50k.jsonl> -o --output <salida.parquet>'''

import argparse, os, sys, pandas as pd
from typing import Optional

# Asociación de argumentos de la línea de comandos con acciones específicas
def parse_args():
    p = argparse.ArgumentParser(description='Agrega transacciones JSONL -> Parquet (BIN/Dia)')
    p.add_argument('--input', '-i', required=True, help='Ruta al JSONL de entrada')
    p.add_argument('--output', '-o', required=True, help='Ruta del Parquet de salida')
    p.add_argument('--chunksize', '-c', type=int, default=20000, help='Tamaño del fragmento para leer el JSONL')
    p.add_argument('--fill-missing-bin', choices=['keep', 'unknown', 'drop'], default='keep',
                   help="Qué hacer con BIN faltantes: 'keep' deja nulos, 'unknown' pone 'UNKNOWN', 'drop' filtra filas")
    p.add_argument('--verbose', '-v', action='store_true', help='Registro detallado')
    return p.parse_args()

def _extract_bin(payment_method_cell) -> Optional[str]:
    try:
        if isinstance(payment_method_cell, dict):
            extra = payment_method_cell.get('extra')
            if isinstance(extra, dict):
                return extra.get('bin')
    except Exception:
        return None
    return None

def _process_chunk(df: pd.DataFrame, fill_missing_bin: str, registro: bool = False) -> pd.DataFrame:
    # Asegurar columnas
    for col in ['payment_method_type', 'created_at', 'amount_in_cents', 'status']:
        if col not in df.columns:
            df[col] = pd.NA

    # Evitar SettingWithCopyWarning: trabajar sobre copia
    df = df.copy()

    # Normalizar 'created_at' a fecha (YYYY-MM-DD) para agrupar transacciones hechas el mismo día
    df['created_at'] = pd.to_datetime(df['created_at'], errors='coerce').dt.strftime('%Y-%m-%d')

    # Extraer BIN desde la estructura anidada
    df['BIN'] = df['payment_method_type'].apply(_extract_bin)

    if fill_missing_bin == 'unknown':
        df['BIN'] = df['BIN'].fillna('UNKNOWN')
    elif fill_missing_bin == 'drop':
        df = df.dropna(subset=['BIN'])

    df['approved_flag'] = (df['status'] == 'APPROVED').astype('int64')
    df['amount_in_cents'] = pd.to_numeric(df['amount_in_cents'], errors='coerce').fillna(0).astype('int64')

    agr = (
        df
        .groupby(['BIN', 'created_at'], dropna=False, as_index=False)
        .agg(Transacciones_Aprovadas=('approved_flag', 'sum'),
             Monto_Total_Aprovado=('amount_in_cents', 'sum'))
    )
    if registro:
        registro_info = f"chunk filas={len(df)} -> grupos={len(agr)}"
        print(registro_info)
    return agr

def procesar_jsonl_a_parquet(in_file: str, out_file: str, chunksize: int = 20000,
                             fill_missing_bin: str = 'keep', registro: bool = False):
    if not os.path.exists(in_file):
        raise FileNotFoundError(in_file)

    parciales = []
    lector = pd.read_json(in_file, lines=True, chunksize=chunksize)
    filas_procesadas = 0
    for index, chunk in enumerate(lector):
        filas_procesadas += len(chunk)
        if registro:
            print(f'Procesando fragmento {index+1}, filas={len(chunk)}')
        agr_chunk = _process_chunk(chunk, fill_missing_bin, registro)
        parciales.append(agr_chunk)

    if len(parciales) == 0:
        vacio = pd.DataFrame(columns=['BIN', 'Dia', 'Transacciones_Aprovadas', 'Monto_Total_Aprovado'])
        vacio.to_parquet(out_file, index=False)
        if registro:
            print('Archivo de entrada vacío o no válido, se escribió un Parquet vacío')
        return

    concat = pd.concat(parciales, ignore_index=True)
    agr_final = (
        concat
        .groupby(['BIN', 'created_at'], dropna=False, as_index=False)
        .agg(Transacciones_Aprovadas=('Transacciones_Aprovadas', 'sum'),
             Monto_Total_Aprovado=('Monto_Total_Aprovado', 'sum'))
    )
    agr_final = agr_final.sort_values(['BIN', 'created_at']).reset_index(drop=True)

    # Renombrar 'created_at' a 'Dia' en la salida
    agr_final = agr_final.rename(columns={'created_at': 'Dia'})

    # Asegurar directorio de salida
    out_dir = os.path.dirname(os.path.abspath(out_file))
    if out_dir and not os.path.exists(out_dir):
        os.makedirs(out_dir, exist_ok=True)

    agr_final.to_parquet(out_file, index=False)
    if registro:
        print(f'Se escribió {out_file}, filas={len(agr_final)}, filas procesadas={filas_procesadas}')

if __name__ == '__main__':
    args = parse_args()
    try:
        procesar_jsonl_a_parquet(args.input, args.output, args.chunksize, args.fill_missing_bin, args.verbose)
    except Exception as e:
        print('Error:', e)
        sys.exit(1)