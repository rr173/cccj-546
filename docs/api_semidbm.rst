===============
API for semidbm
===============

.. autofunction:: semidbm.db.open


.. autoclass:: semidbm.db._SemiDBM
    :members:

Range reviews
=============

.. autoclass:: semidbm.review.Review
    :members:

.. autoclass:: semidbm.review.ReleaseCredential
    :members:

Expiry takedown and investigation holds
=======================================

.. autoclass:: semidbm.retention.Evidence
    :members:

Read transactions
=================

.. autoclass:: semidbm.transaction.ReadTransaction
    :members:

Correction orders
=================

A correction order is a batch revision submitted under a caller chosen,
unique order id.  A successful submission becomes the current change
source of every key it touches; as long as it stays the source of all of
them it can be withdrawn as one unit, restoring each key's pre-order
content (or absent state) and previous change source.

.. autoclass:: semidbm.corrections.CorrectionOrder
    :members:

Exceptions
==========

.. autoclass:: semidbm.exceptions.ExpiryError
    :members:

.. autoclass:: semidbm.exceptions.WatermarkError
    :members:

.. autoclass:: semidbm.exceptions.HoldError
    :members:

.. autoclass:: semidbm.exceptions.HoldClosed
    :members:

.. autoclass:: semidbm.exceptions.TransactionError
    :members:

.. autoclass:: semidbm.exceptions.CorrectionError
    :members:

.. autoclass:: semidbm.exceptions.CorrectionConflict
    :members:
