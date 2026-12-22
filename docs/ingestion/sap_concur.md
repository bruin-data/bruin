# SAP Concur

[SAP Concur](https://www.concur.com/) manages travel, expenses, and supplier invoices.

Bruin supports SAP Concur as a source for [Ingestr assets](/assets/ingestr), and you can use it to ingest Concur Invoice data into your data platform: invoices, the purchase orders and goods receipts they're matched to, vendors, and invoice payments.

## Configuration

### Step 1: Add a connection to the .bruin.yml file

```yaml
connections:
    concur:
        - name: "concur"
          client_id: "your_client_id"
          client_secret: "your_client_secret"
          refresh_token: "your_refresh_token"
          geolocation: "us"
```

- `client_id` (required): The client ID of the app SAP Concur registered for your company.
- `client_secret` (required): The client secret of that app.
- `refresh_token` (required): A company-level refresh token. A new access token is fetched from it on each run. Refresh tokens last 6 months.
- `geolocation` (optional): Your Concur data center. Defaults to `us`. One of `us`, `us2`, `emea`, `eu2`, `apj1`, `usg`, `glz`, `us-impl`, or `emea-impl`. It's the first part of the geolocation URL Concur gives you: `https://emea.api.concursolutions.com` means `emea`.
- `lang` (optional): The language for `localized_data`, such as `en`, `de`, or `fr`.
- `access_token` (optional): A ready access token to use instead of `client_id`, `client_secret`, and `refresh_token`. Concur access tokens expire after one hour, so this only suits short tests.

To get these values, ask your SAP Concur representative to register an app for your company, then exchange a company request token for a refresh token as described in Concur's [company level authentication guide](https://developer.concur.com/api-reference/authentication/company-auth.html). The app needs the Invoice scopes for the tables you load, such as `INVPMT` for invoices and `INVPO` for purchase orders.

### Step 2: Create an asset file for data ingestion

Create a YAML file (e.g. concur_ingestion.yml) inside the assets folder:

```yaml
name: public.concur_invoices
type: ingestr

parameters:
  source_connection: concur
  source_table: 'invoices'

  destination: postgres
```

- `name`: The name of the asset.
- `type`: Set to `ingestr`.
- `source_connection`: The name of the SAP Concur connection defined in `.bruin.yml`.
- `source_table`: One of the tables below.
- `destination`: The destination platform/type, for example `postgres`.

### Step 3: [Run](/commands/run) asset to ingest data

```bash
bruin run assets/concur_ingestion.yml
```

## Available Source Tables

| Table | Primary Key | Incremental Key | Incremental Strategy | Details |
| ----- | ----------- | --------------- | -------------------- | ------- |
| `invoice_digests` | `ID` | `LastModifiedDate` | merge | A summary of each invoice: amount, vendor, approval and payment status, and dates |
| `invoices` | `ID` | `LastModifiedDate` | merge | The full invoice, with line items and allocations as JSON columns |
| `purchase_orders` | `ID` | - | replace | Purchase orders referenced by any invoice |
| `purchase_order_receipts` | `PurchaseOrderNumber`, `LineItemExternalID`, `GoodsReceiptNumber` | - | replace | All goods receipts on the purchase orders referenced by any invoice |
| `vendors` | `ID` | - | replace | All vendors, approved and unapproved |
| `invoice_payments` | `requestId` | `paymentStatusDate` | merge | Payments made through Concur Invoice Pay |
| `localized_data` | `Type`, `Code`, `LangCode` | - | replace | Readable names for Concur's codes, such as approval and payment statuses |

## Incremental behavior and limitations

- Deleted invoices stay in `invoice_digests` and `invoices` with `IsDeleted` set, so filter on it when you only want live invoices.
- Concur has no endpoint that lists purchase orders, so `purchase_orders` and `purchase_order_receipts` read every invoice on each run and load the purchase orders they reference. Purchase orders that no invoice references yet can't be loaded.
