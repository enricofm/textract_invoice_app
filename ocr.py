import io
import os
from pdf2image import convert_from_path, pdfinfo_from_path

POPPLER_PATHS = [
    r"C:\Program Files\poppler-25.07.0\Library\bin",
    r"C:\Program Files\poppler\Library\bin",
    r"C:\Program Files (x86)\poppler\Library\bin",
    r"C:\poppler\poppler-24.08.0\Library\bin",
    r"C:\poppler\Library\bin",
    r"C:\ProgramData\chocolatey\lib\poppler\tools\Library\bin",
]


def find_poppler_path():
    return next((p for p in POPPLER_PATHS if os.path.exists(p)), None)


def parse_expense_response(response, result):
    for expense_doc in response["ExpenseDocuments"]:
        for summary_field in expense_doc["SummaryFields"]:
            field_data = {}
            if "LabelDetection" in summary_field:
                field_data['label'] = summary_field["LabelDetection"].get("Text", "")
                field_data['label_confidence'] = summary_field["LabelDetection"].get("Confidence", 0)
            if "ValueDetection" in summary_field:
                field_data['value'] = summary_field["ValueDetection"].get("Text", "")
                field_data['value_confidence'] = summary_field["ValueDetection"].get("Confidence", 0)
            if field_data:
                result['summary_fields'].append(field_data)

        for line_item_group in expense_doc["LineItemGroups"]:
            for line_item in line_item_group["LineItems"]:
                item_data = {}
                for expense_field in line_item["LineItemExpenseFields"]:
                    label = expense_field["LabelDetection"].get("Text", "") if "LabelDetection" in expense_field else "unknown"
                    if "ValueDetection" in expense_field:
                        item_data[label] = expense_field["ValueDetection"].get("Text", "")
                if item_data:
                    result['line_items'].append(item_data)


def extract_tables_from_document(client, document_bytes):
    response = client.analyze_document(
        Document={'Bytes': document_bytes},
        FeatureTypes=['TABLES']
    )

    blocks = response['Blocks']
    block_map = {block['Id']: block for block in blocks}
    tables = []

    for table_block in (b for b in blocks if b['BlockType'] == 'TABLE'):
        table_data = []

        for relationship in table_block.get('Relationships', []):
            if relationship['Type'] != 'CHILD':
                continue

            rows = {}
            for cell_id in relationship['Ids']:
                cell = block_map.get(cell_id)
                if not cell or cell['BlockType'] != 'CELL':
                    continue

                words = []
                for rel in cell.get('Relationships', []):
                    if rel['Type'] == 'CHILD':
                        for word_id in rel['Ids']:
                            word_block = block_map.get(word_id)
                            if word_block and word_block['BlockType'] == 'WORD':
                                words.append(word_block.get('Text', ''))

                rows.setdefault(cell.get('RowIndex', 0), {})[cell.get('ColumnIndex', 0)] = ' '.join(words)

            for row_idx in sorted(rows):
                table_data.append([rows[row_idx][col_idx] for col_idx in sorted(rows[row_idx])])

        if table_data:
            tables.append(table_data)

    return tables


def convert_page_to_image(path, page_num, poppler_path):
    images = convert_from_path(path, first_page=page_num, last_page=page_num, dpi=300, poppler_path=poppler_path)
    if not images:
        raise RuntimeError(f"Failed to convert PDF page {page_num} to image")

    img_byte_arr = io.BytesIO()
    images[0].save(img_byte_arr, format='PNG')
    return img_byte_arr.getvalue()


def extract_complete_invoice_data(client, document_path):
    with open(document_path, 'rb') as f:
        document_bytes = f.read()

    result = {
        'summary_fields': [],
        'line_items': [],
        'tables': []
    }

    try:
        print("Processing document with analyze_expense...")
        parse_expense_response(client.analyze_expense(Document={'Bytes': document_bytes}), result)

    except Exception as e:
        if 'UnsupportedDocumentException' not in str(e):
            raise

        print(f"PDF not supported directly, converting pages to images: {e}")
        poppler_path = find_poppler_path()
        num_pages = pdfinfo_from_path(document_path, poppler_path=poppler_path).get('Pages', 1)
        print(f"Processing {num_pages} page(s)...")

        for page_num in range(1, num_pages + 1):
            try:
                print(f"Processing page {page_num}/{num_pages}...")
                page_bytes = convert_page_to_image(document_path, page_num, poppler_path)
                parse_expense_response(client.analyze_expense(Document={'Bytes': page_bytes}), result)
                result['tables'].extend(extract_tables_from_document(client, page_bytes))
            except Exception as page_error:
                print(f"Error processing page {page_num}: {page_error}")

    if not result['tables']:
        try:
            print("Extracting tables from document...")
            result['tables'] = extract_tables_from_document(client, document_bytes)
        except Exception as e:
            print(f"Table extraction error: {e}")

    return result
