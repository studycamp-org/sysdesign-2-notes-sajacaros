// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

/// 원장과 지갑을 한 컨트랙트에 둔다.
/// - 지갑: 판매자별 현재 잔액 (wallet)
/// - 원장: 덧붙이기만 하는 Entry 이벤트. 거래마다 차변 한 줄, 대변 한 줄
/// record() 한 번이 트랜잭션 하나라서 둘은 함께 반영되거나 함께 취소된다.
/// 잔액을 직접 고치거나 기록을 지우는 함수는 일부러 만들지 않았다.
contract PaymentLedger {
    enum State { None, Recorded, Reversed }

    struct Order {
        bytes32 seller;
        uint128 amount;
        State state;
    }

    bytes32 public constant BUYER = "buyer";
    address public immutable operator;

    mapping(bytes32 seller => uint256) public wallet;
    mapping(bytes32 orderId => Order) public orders;

    event Entry(bytes32 indexed orderId, bytes32 indexed account, uint256 debit, uint256 credit, bool reversal);

    error NotOperator();
    error ZeroAmount();
    error AlreadyRecorded(bytes32 orderId);
    error NotRecorded(bytes32 orderId);

    modifier onlyOperator() {
        if (msg.sender != operator) revert NotOperator();
        _;
    }

    constructor() {
        operator = msg.sender;
    }

    /// 결제 한 건을 적는다. payment_order_id 가 멱등 키라서 같은 주문은 두 번 적히지 않는다.
    function record(bytes32 orderId, bytes32 seller, uint128 amount) external onlyOperator {
        if (amount == 0) revert ZeroAmount();
        if (orders[orderId].state != State.None) revert AlreadyRecorded(orderId);
        orders[orderId] = Order(seller, amount, State.Recorded);
        wallet[seller] += amount;
        emit Entry(orderId, BUYER, amount, 0, false);
        emit Entry(orderId, seller, 0, amount, false);
    }

    /// 틀린 기록은 지우지 않고 반대 분개를 덧붙인다.
    function reverse(bytes32 orderId) external onlyOperator {
        Order storage o = orders[orderId];
        if (o.state != State.Recorded) revert NotRecorded(orderId);
        o.state = State.Reversed;
        wallet[o.seller] -= o.amount;
        emit Entry(orderId, BUYER, 0, o.amount, true);
        emit Entry(orderId, o.seller, o.amount, 0, true);
    }
}
