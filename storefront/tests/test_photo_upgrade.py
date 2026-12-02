"""photo_upgrade.py: padding to a white square, and add_photos recording where a photo came from."""
from __future__ import annotations

import io

from PIL import Image

from storefront.app import db, photo_upgrade, product_details


def jpeg(size, color="red") -> bytes:
    out = io.BytesIO()
    Image.new("RGB", size, color).save(out, "JPEG")
    return out.getvalue()


def test_square_on_white_centres_the_photo():
    with Image.open(io.BytesIO(photo_upgrade.square_on_white(jpeg((1000, 600))))) as square:
        assert square.size == (1000, 1000)
        assert square.getpixel((500, 50))[0] > 250 and square.getpixel((500, 50))[1] > 250   # white band
        assert square.getpixel((500, 500))[1] < 40                                           # the photo


def test_add_photos_records_its_source(imported):
    conn = db.connect(imported.db_path, writer=True)
    product_id = conn.execute("SELECT id FROM products ORDER BY id LIMIT 1").fetchone()[0]
    assert product_details.add_photos(conn, imported.images_dir, product_id, [jpeg((900, 900))],
                                      source=photo_upgrade.SOURCE, reason="Larger photo from TCGplayer") == 1
    row = conn.execute("SELECT source_url FROM product_images WHERE product_id = ? ORDER BY id DESC LIMIT 1",
                       (product_id,)).fetchone()
    assert row[0] == photo_upgrade.SOURCE
    assert conn.execute("SELECT reason FROM product_changes WHERE product_id = ? ORDER BY id DESC LIMIT 1",
                        (product_id,)).fetchone()[0] == "Larger photo from TCGplayer"
