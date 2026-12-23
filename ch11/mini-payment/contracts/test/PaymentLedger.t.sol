// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {PaymentLedger} from "../src/PaymentLedger.sol";

interface Vm {
    function prank(address) external;
    function expectRevert(bytes calldata) external;
    function expectRevert() external;
}

contract PaymentLedgerTest {
    Vm constant vm = Vm(address(uint160(uint256(keccak256("hevm cheat code")))));
    PaymentLedger l;

    function setUp() public { l = new PaymentLedger(); }

    function test_record_updates_wallet() public {
        l.record("po1", "book", 18000);
        l.record("po2", "book", 2000);
        assert(l.wallet("book") == 20000);
    }

    function test_same_order_is_rejected() public {
        l.record("po1", "book", 18000);
        vm.expectRevert(abi.encodeWithSelector(PaymentLedger.AlreadyRecorded.selector, bytes32("po1")));
        l.record("po1", "book", 18000);
        assert(l.wallet("book") == 18000);
    }

    function test_reverse_once_and_order_stays_used() public {
        l.record("po1", "book", 18000);
        l.reverse("po1");
        assert(l.wallet("book") == 0);
        vm.expectRevert(abi.encodeWithSelector(PaymentLedger.NotRecorded.selector, bytes32("po1")));
        l.reverse("po1");
        vm.expectRevert(abi.encodeWithSelector(PaymentLedger.AlreadyRecorded.selector, bytes32("po1")));
        l.record("po1", "book", 18000);
    }

    function test_only_operator() public {
        vm.prank(address(0xBEEF));
        vm.expectRevert(abi.encodeWithSelector(PaymentLedger.NotOperator.selector));
        l.record("po1", "book", 1);
    }

    function test_zero_amount() public {
        vm.expectRevert(abi.encodeWithSelector(PaymentLedger.ZeroAmount.selector));
        l.record("po1", "book", 0);
    }

    function test_no_way_to_set_balance() public {
        (bool ok,) = address(l).call(abi.encodeWithSignature("setBalance(bytes32,uint256)", bytes32("book"), 1e6));
        assert(!ok);
    }
}
