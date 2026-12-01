-- =================================================================
-- SCRIPT UNTUK MEMBUAT INDEKS AccountID PADA FactTransaction (DWH)
-- Deskripsi: Aman dijalankan ulang, baik pada DWH baru maupun DWH yang sudah ada.
-- Jalankan setelah 01_create_tables.sql.
-- Catatan: pembuatan indeks mengunci FactTransaction; jalankan saat Load_FactTransaction tidak berjalan.
-- =================================================================

USE DWH;
GO

-- Indeks agar sp_BalancePerCustomer menjumlahkan transaksi hanya untuk rekening nasabah yang dicari,
-- bukan seluruh tabel fakta
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_FactTransaction_AccountID'
      AND object_id = OBJECT_ID('FactTransaction')
)
BEGIN
    PRINT 'Creating index IX_FactTransaction_AccountID...';
    CREATE NONCLUSTERED INDEX IX_FactTransaction_AccountID
        ON FactTransaction (AccountID)
        INCLUDE (TransactionType, Amount);
    PRINT 'Index IX_FactTransaction_AccountID created successfully.';
END
ELSE
    PRINT 'Index IX_FactTransaction_AccountID already exists.';
GO
