#!/usr/bin/env python3
"""
ETL Pipeline Demo

Runs a complete ETL workflow demonstrating:
- Extract from CSV
- Transform data
- Load to Parquet
- Display results
"""
import sys
import os
from pathlib import Path

# Add scripts to path
sys.path.insert(0, str(Path(__file__).parent / 'scripts'))

import pandas as pd
from extract import CSVExtractor
from transform import clean_sales_data, calculate_revenue, aggregate_sales, calculate_kpis
from load import FileLoader, save_to_parquet, save_to_csv

def main():
    print("="*60)
    print("ETL Pipeline Demo")
    print("="*60)

    # ============================================================================
    # STEP 1: EXTRACT
    # ============================================================================
    print("\n📥 STEP 1: EXTRACT")
    print("-" * 60)

    extractor = CSVExtractor(base_path="data/raw")
    raw_data = extractor.extract(filename="sample_sales.csv")

    print(f"✓ Extracted {len(raw_data)} rows from CSV")
    print(f"  Columns: {list(raw_data.columns)}")
    print("\nSample data:")
    print(raw_data.head(3).to_string(index=False))

    # ============================================================================
    # STEP 2: TRANSFORM
    # ============================================================================
    print("\n🔄 STEP 2: TRANSFORM")
    print("-" * 60)

    # Clean the data
    print("  • Cleaning data...")
    cleaned_data = clean_sales_data(
        raw_data,
        remove_duplicates=True,
        handle_nulls='mean',
        standardize_columns=True,
        date_columns=['order_date', 'ship_date']
    )

    # Calculate revenue
    print("  • Calculating revenue...")
    transformed_data = calculate_revenue(
        cleaned_data,
        quantity_col='quantity',
        unit_price_col='unit_price',
        discount_col='discount',
        output_col='revenue'
    )

    # Add profit calculation
    print("  • Calculating profit (assuming 70% cost)...")
    transformed_data['cost'] = transformed_data['revenue'] * 0.7
    transformed_data['profit'] = transformed_data['revenue'] - transformed_data['cost']

    # Calculate KPIs
    print("  • Computing KPIs...")
    kpis = calculate_kpis(
        transformed_data,
        kpis=['total_revenue', 'average_order_value']
    )

    print(f"\n✓ Transformation complete")
    print(f"  Records: {len(transformed_data)}")
    print(f"  Total Revenue: ${transformed_data['revenue'].sum():,.2f}")
    print(f"  Total Profit: ${transformed_data['profit'].sum():,.2f}")

    # ============================================================================
    # STEP 3: AGGREGATE
    # ============================================================================
    print("\n📊 STEP 3: AGGREGATE")
    print("-" * 60)

    # Aggregate by store
    print("  • Aggregating by store...")
    store_agg = aggregate_sales(
        transformed_data,
        group_by=['store_id'],
        aggregations={
            'revenue': 'sum',
            'profit': 'sum',
            'order_id': 'count'
        }
    )

    print("\nSales by Store:")
    print(store_agg.to_string(index=False))

    # ============================================================================
    # STEP 4: LOAD
    # ============================================================================
    print("\n💾 STEP 4: LOAD")
    print("-" * 60)

    # Create output directory
    output_dir = Path("data/processed")
    output_dir.mkdir(parents=True, exist_ok=True)

    # Save as Parquet
    print("  • Saving to Parquet...")
    parquet_path = save_to_parquet(
        transformed_data,
        filepath=str(output_dir / "sales_processed.parquet")
    )
    print(f"    → {parquet_path}")

    # Save as CSV
    print("  • Saving to CSV...")
    csv_path = save_to_csv(
        store_agg,
        filepath=str(output_dir / "sales_by_store.csv")
    )
    print(f"    → {csv_path}")

    # Save aggregated data
    agg_path = save_to_csv(
        transformed_data,
        filepath=str(output_dir / "sales_all.csv")
    )
    print(f"    → {agg_path}")

    # ============================================================================
    # SUMMARY
    # ============================================================================
    print("\n" + "="*60)
    print("📈 SUMMARY")
    print("="*60)

    print(f"\nTotal Orders: {len(transformed_data)}")
    print(f"Total Revenue: ${transformed_data['revenue'].sum():,.2f}")
    print(f"Total Cost: ${transformed_data['cost'].sum():,.2f}")
    print(f"Total Profit: ${transformed_data['profit'].sum():,.2f}")
    print(f"Profit Margin: {(transformed_data['profit'].sum() / transformed_data['revenue'].sum() * 100):.1f}%")

    print(f"\nAverage Order Value: ${transformed_data['revenue'].mean():,.2f}")
    print(f"Avg Quantity per Order: {transformed_data['quantity'].mean():.1f}")

    print(f"\nTop 3 Stores by Revenue:")
    top_stores = store_agg.nlargest(3, 'revenue')
    for _, row in top_stores.iterrows():
        print(f"  {row['store_id']}: ${row['revenue']:,.2f}")

    print("\n" + "="*60)
    print("✅ ETL Pipeline Complete!")
    print("="*60)

    return {
        'records': len(transformed_data),
        'revenue': transformed_data['revenue'].sum(),
        'profit': transformed_data['profit'].sum()
    }

if __name__ == '__main__':
    results = main()
